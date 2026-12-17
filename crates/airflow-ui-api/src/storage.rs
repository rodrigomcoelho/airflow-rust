//! The 22 global localStorage keys, their defaults and the scoped key builders.
//!
//! Sources:
//! - `airflow-core/src/airflow/ui/src/constants/localStorage.ts` (keys, scoped builders, pruning).
//! - `airflow-core/src/airflow/ui/src/hooks/useUserSettings.ts` (defaults).
//! - `TimezoneProvider.tsx:44`, `DetailsLayout.tsx:102,118`, `Logs.tsx:77-82`,
//!   `DagsList.tsx:144,168`, `Dashboard.tsx:60`, `Graph.tsx:77`.
//!
//! Upstream stores values with `usehooks-ts`, which JSON-encodes them (`"dags"` including the
//! quotes, `true`, `["downstream"]`). [`UserSettings::load`] decodes the same way and falls back
//! to the documented default whenever the stored value is absent or not valid JSON.

use std::collections::HashMap;

use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;

/// The minimal browser storage surface; implemented by the wasm client and by tests.
pub trait LocalStorage {
    fn get(&self, key: &str) -> Option<String>;
    fn set(&mut self, key: &str, value: &str);
    fn remove(&mut self, key: &str);
}

/// An in-memory store useful for SSR snapshots and unit tests.
#[derive(Debug, Clone, Default)]
pub struct MemoryStorage {
    values: HashMap<String, String>,
}

impl MemoryStorage {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn insert(&mut self, key: impl Into<String>, value: impl Into<String>) {
        self.values.insert(key.into(), value.into());
    }

    pub fn keys(&self) -> impl Iterator<Item = &str> {
        self.values.keys().map(String::as_str)
    }
}

impl LocalStorage for MemoryStorage {
    fn get(&self, key: &str) -> Option<String> {
        self.values.get(key).cloned()
    }

    fn set(&mut self, key: &str, value: &str) {
        self.values.insert(key.to_string(), value.to_string());
    }

    fn remove(&mut self, key: &str) {
        self.values.remove(key);
    }
}

/// The 22 global keys, in upstream declaration order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StorageKey {
    Timezone,
    DefaultDagView,
    DagsListDisplay,
    DagsListShowFolders,
    LogWrap,
    LogShowTimestamp,
    LogShowSource,
    LogShowLogLevel,
    VersionIndicatorDisplayMode,
    CollapsedUiAlerts,
    ShowAllDependencies,
    DefaultGraphDirection,
    DefaultTaskGroupsExpanded,
    ClearRunDefaultOptions,
    ClearTaskInstanceDefaultOptions,
    ClearPreventRunningTask,
    ClearKeepTaskState,
    MarkTaskInstanceDefaultOptions,
    DefaultTaskInstanceTab,
    DefaultLandingPage,
    DefaultMatchAnywhere,
    DagsListShowRecentTasks,
}

impl StorageKey {
    pub const ALL: &'static [StorageKey] = &[
        StorageKey::Timezone,
        StorageKey::DefaultDagView,
        StorageKey::DagsListDisplay,
        StorageKey::DagsListShowFolders,
        StorageKey::LogWrap,
        StorageKey::LogShowTimestamp,
        StorageKey::LogShowSource,
        StorageKey::LogShowLogLevel,
        StorageKey::VersionIndicatorDisplayMode,
        StorageKey::CollapsedUiAlerts,
        StorageKey::ShowAllDependencies,
        StorageKey::DefaultGraphDirection,
        StorageKey::DefaultTaskGroupsExpanded,
        StorageKey::ClearRunDefaultOptions,
        StorageKey::ClearTaskInstanceDefaultOptions,
        StorageKey::ClearPreventRunningTask,
        StorageKey::ClearKeepTaskState,
        StorageKey::MarkTaskInstanceDefaultOptions,
        StorageKey::DefaultTaskInstanceTab,
        StorageKey::DefaultLandingPage,
        StorageKey::DefaultMatchAnywhere,
        StorageKey::DagsListShowRecentTasks,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            StorageKey::Timezone => "timezone",
            StorageKey::DefaultDagView => "default_dag_view",
            StorageKey::DagsListDisplay => "dags_list_display",
            StorageKey::DagsListShowFolders => "dags_list_show_folders",
            StorageKey::LogWrap => "log_wrap",
            StorageKey::LogShowTimestamp => "log_show_timestamp",
            StorageKey::LogShowSource => "log_show_source",
            StorageKey::LogShowLogLevel => "log_show_log_level",
            StorageKey::VersionIndicatorDisplayMode => "version_indicator_display_mode",
            StorageKey::CollapsedUiAlerts => "collapsed_ui_alerts",
            StorageKey::ShowAllDependencies => "show_all_dependencies",
            StorageKey::DefaultGraphDirection => "default_graph_direction",
            StorageKey::DefaultTaskGroupsExpanded => "default_task_groups_expanded",
            StorageKey::ClearRunDefaultOptions => "clear_run_default_options",
            StorageKey::ClearTaskInstanceDefaultOptions => "clear_task_instance_default_options",
            StorageKey::ClearPreventRunningTask => "clear_prevent_running_task",
            StorageKey::ClearKeepTaskState => "clear_keep_task_state",
            StorageKey::MarkTaskInstanceDefaultOptions => "mark_task_instance_default_options",
            StorageKey::DefaultTaskInstanceTab => "default_task_instance_tab",
            StorageKey::DefaultLandingPage => "default_landing_page",
            StorageKey::DefaultMatchAnywhere => "default_match_anywhere",
            StorageKey::DagsListShowRecentTasks => "dags_list_show_recent_tasks",
        }
    }
}

impl std::fmt::Display for StorageKey {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// The static default of a key; `Runtime` keys need a value from the page (system zone, config).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StorageDefault {
    Bool(bool),
    Text(&'static str),
    List(&'static [&'static str]),
    /// `TimezoneProvider` falls back to the browser's system zone.
    SystemTimezone,
    /// `Logs` falls back to the `default_wrap` config option.
    ConfigBool(&'static str),
}

impl StorageKey {
    pub const fn default_value(self) -> StorageDefault {
        match self {
            StorageKey::Timezone => StorageDefault::SystemTimezone,
            StorageKey::DefaultDagView => StorageDefault::Text("grid"),
            StorageKey::DagsListDisplay => StorageDefault::Text("card"),
            StorageKey::DagsListShowFolders => StorageDefault::Bool(true),
            StorageKey::LogWrap => StorageDefault::ConfigBool("default_wrap"),
            StorageKey::LogShowTimestamp => StorageDefault::Bool(true),
            StorageKey::LogShowSource => StorageDefault::Bool(false),
            StorageKey::LogShowLogLevel => StorageDefault::Bool(true),
            StorageKey::VersionIndicatorDisplayMode => StorageDefault::Text("all"),
            StorageKey::CollapsedUiAlerts => StorageDefault::Bool(false),
            StorageKey::ShowAllDependencies => StorageDefault::Bool(false),
            StorageKey::DefaultGraphDirection => StorageDefault::Text("RIGHT"),
            StorageKey::DefaultTaskGroupsExpanded => StorageDefault::Bool(false),
            StorageKey::ClearRunDefaultOptions => StorageDefault::List(&["existingTasks"]),
            StorageKey::ClearTaskInstanceDefaultOptions => StorageDefault::List(&["downstream"]),
            StorageKey::ClearPreventRunningTask => StorageDefault::Bool(true),
            StorageKey::ClearKeepTaskState => StorageDefault::Bool(false),
            StorageKey::MarkTaskInstanceDefaultOptions => StorageDefault::List(&[]),
            StorageKey::DefaultTaskInstanceTab => StorageDefault::Text("logs"),
            StorageKey::DefaultLandingPage => StorageDefault::Text("dashboard"),
            StorageKey::DefaultMatchAnywhere => StorageDefault::Bool(false),
            StorageKey::DagsListShowRecentTasks => StorageDefault::Bool(true),
        }
    }
}

/// Values that depend on the runtime rather than a constant.
#[derive(Debug, Clone)]
pub struct DynamicDefaults {
    /// `Intl.DateTimeFormat().resolvedOptions().timeZone` in the browser.
    pub system_timezone: String,
    /// `[core] default_wrap`; exposed as `/ui/config.default_wrap`.
    pub default_wrap: bool,
}

impl DynamicDefaults {
    pub fn new(system_timezone: impl Into<String>, default_wrap: bool) -> Self {
        Self {
            system_timezone: system_timezone.into(),
            default_wrap,
        }
    }
}

/// The user's browser-local settings, already decoded and defaulted.
#[derive(Debug, Clone, PartialEq)]
pub struct UserSettings {
    pub timezone: String,
    pub default_dag_view: String,
    pub dags_list_display: String,
    pub dags_list_show_folders: bool,
    pub log_wrap: bool,
    pub log_show_timestamp: bool,
    pub log_show_source: bool,
    pub log_show_log_level: bool,
    pub version_indicator_display_mode: String,
    pub collapsed_ui_alerts: bool,
    pub show_all_dependencies: bool,
    pub default_graph_direction: String,
    pub default_task_groups_expanded: bool,
    pub clear_run_default_options: Vec<String>,
    pub clear_task_instance_default_options: Vec<String>,
    pub clear_prevent_running_task: bool,
    pub clear_keep_task_state: bool,
    pub mark_task_instance_default_options: Vec<String>,
    pub default_task_instance_tab: String,
    pub default_landing_page: String,
    pub default_match_anywhere: bool,
    pub dags_list_show_recent_tasks: bool,
}

impl UserSettings {
    /// Read every key from `storage`, falling back per key exactly like `useLocalStorage`.
    pub fn load(storage: &impl LocalStorage, dynamic: DynamicDefaults) -> Self {
        let text = |key: StorageKey, fallback: &str| {
            read(storage, key).unwrap_or_else(|| fallback.to_string())
        };
        let flag = |key: StorageKey, fallback: bool| read(storage, key).unwrap_or(fallback);
        let list = |key: StorageKey, fallback: &[&str]| {
            read::<Vec<String>>(storage, key)
                .unwrap_or_else(|| fallback.iter().map(|v| v.to_string()).collect())
        };

        Self {
            timezone: text(StorageKey::Timezone, &dynamic.system_timezone),
            default_dag_view: text(StorageKey::DefaultDagView, "grid"),
            dags_list_display: text(StorageKey::DagsListDisplay, "card"),
            dags_list_show_folders: flag(StorageKey::DagsListShowFolders, true),
            log_wrap: flag(StorageKey::LogWrap, dynamic.default_wrap),
            log_show_timestamp: flag(StorageKey::LogShowTimestamp, true),
            log_show_source: flag(StorageKey::LogShowSource, false),
            log_show_log_level: flag(StorageKey::LogShowLogLevel, true),
            version_indicator_display_mode: text(StorageKey::VersionIndicatorDisplayMode, "all"),
            collapsed_ui_alerts: flag(StorageKey::CollapsedUiAlerts, false),
            show_all_dependencies: flag(StorageKey::ShowAllDependencies, false),
            default_graph_direction: text(StorageKey::DefaultGraphDirection, "RIGHT"),
            default_task_groups_expanded: flag(StorageKey::DefaultTaskGroupsExpanded, false),
            clear_run_default_options: list(StorageKey::ClearRunDefaultOptions, &["existingTasks"]),
            clear_task_instance_default_options: list(
                StorageKey::ClearTaskInstanceDefaultOptions,
                &["downstream"],
            ),
            clear_prevent_running_task: flag(StorageKey::ClearPreventRunningTask, true),
            clear_keep_task_state: flag(StorageKey::ClearKeepTaskState, false),
            mark_task_instance_default_options: list(
                StorageKey::MarkTaskInstanceDefaultOptions,
                &[],
            ),
            default_task_instance_tab: text(StorageKey::DefaultTaskInstanceTab, "logs"),
            default_landing_page: text(StorageKey::DefaultLandingPage, "dashboard"),
            default_match_anywhere: flag(StorageKey::DefaultMatchAnywhere, false),
            dags_list_show_recent_tasks: flag(StorageKey::DagsListShowRecentTasks, true),
        }
    }

    /// `LandingPage.tsx:23-31`: only the exact value `"dags"` moves the root to the Dag list.
    pub fn lands_on_dags(&self) -> bool {
        self.default_landing_page == "dags"
    }

    /// `getDefaultTaskInstanceTabPath` (`utils/links.ts:113-116`): unknown values map to the
    /// index route, which is Logs.
    pub fn task_instance_tab_path(&self) -> &'static str {
        task_instance_default_path(&self.default_task_instance_tab)
    }

    /// True when `default_dag_view` would render a Dag panel; unknown values render no panel,
    /// like the upstream switch.
    pub fn dag_view(&self) -> Option<DagView> {
        match self.default_dag_view.as_str() {
            "grid" => Some(DagView::Grid),
            "gantt" => Some(DagView::Gantt),
            "graph" => Some(DagView::Graph),
            _ => None,
        }
    }

    /// `DagsList.tsx:144`: unknown values fall back to the card layout (`display !== "table"`).
    pub fn dags_list_is_table(&self) -> bool {
        self.dags_list_display == "table"
    }
}

/// A typed view of `default_dag_view`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DagView {
    Grid,
    Gantt,
    Graph,
}

/// `DEFAULT_TASK_INSTANCE_TAB_PATHS` (`constants/tab.ts:61-69`): logs is the index (`""`).
pub fn task_instance_default_path(tab: &str) -> &'static str {
    match tab {
        "asset_events" => "asset_events",
        "code" => "code",
        "details" => "details",
        "events" => "events",
        "logs" => "",
        "rendered_templates" => "rendered_templates",
        "xcom" => "xcom",
        _ => "",
    }
}

/// Decode one stored value; `None` when absent or not valid JSON (upstream falls back too).
pub fn read<T: DeserializeOwned>(storage: &impl LocalStorage, key: StorageKey) -> Option<T> {
    read_key(storage, key.as_str())
}

/// Decode one arbitrary key the way `usehooks-ts` does; `None` when absent or not valid JSON.
pub fn read_key<T: DeserializeOwned>(storage: &impl LocalStorage, key: &str) -> Option<T> {
    serde_json::from_str(&storage.get(key)?).ok()
}

/// Encode and store one value the way `usehooks-ts` does.
pub fn write<T: Serialize>(
    storage: &mut impl LocalStorage,
    key: StorageKey,
    value: &T,
) -> serde_json::Result<()> {
    write_key(storage, key.as_str(), value)
}

/// Encode and store one arbitrary key the way `usehooks-ts` does.
pub fn write_key<T: Serialize>(
    storage: &mut impl LocalStorage,
    key: &str,
    value: &T,
) -> serde_json::Result<()> {
    let encoded = serde_json::to_string(value)?;
    storage.set(key, &encoded);
    Ok(())
}

/// `dag_runs_limit-<dagId>` (`localStorage.ts:50`).
pub fn dag_runs_limit_key(dag_id: &str) -> String {
    format!("dag_runs_limit-{dag_id}")
}

/// `direction-<dagId>` (`localStorage.ts:51`).
pub fn direction_key(dag_id: &str) -> String {
    format!("direction-{dag_id}")
}

/// `<dagId>/open-groups` (`localStorage.ts:52`).
pub fn open_groups_key(dag_id: &str) -> String {
    format!("{dag_id}/open-groups")
}

/// `<dagId>/all-groups` (`localStorage.ts:53`).
pub fn all_groups_key(dag_id: &str) -> String {
    format!("{dag_id}/all-groups")
}

/// `dataTable:<modelName>:columnVisibility` (`DataTable.tsx:208-211`).
///
/// Tables sharing a `modelName` share hidden columns; changing the model name
/// resets the stored state for existing users.
pub fn column_visibility_key(model_name: &str) -> String {
    format!("dataTable:{model_name}:columnVisibility")
}

/// `<page>-table-sort` after replacing `/` with `-` and dropping the leading slash
/// (`localStorage.ts:56`).
pub fn table_sort_key(page_name: &str) -> String {
    format!("{}-table-sort", scoped_page(page_name))
}

/// `<page>-preset-filters` (`localStorage.ts:57-58`).
pub fn preset_filters_key(page_name: &str) -> String {
    format!("{}-preset-filters", scoped_page(page_name))
}

/// `<page>-preset-filters-default` (`localStorage.ts:59-60`).
pub fn preset_filters_default_key(page_name: &str) -> String {
    format!("{}-preset-filters-default", scoped_page(page_name))
}

/// `advanced_search-<id>` (`localStorage.ts:63`).
pub fn advanced_search_key(id: &str) -> String {
    format!("advanced_search-{id}")
}

fn scoped_page(page_name: &str) -> String {
    let replaced = page_name.replace('/', "-");
    replaced.get(1..).unwrap_or("").to_string()
}

/// `pruneLegacyDependencyKeys`: pre-consolidation `dependencies-<dag_id>` keys are stale.
pub fn is_legacy_dependency_key(key: &str) -> bool {
    key.starts_with("dependencies-")
}

/// `pruneLegacyTagFilterKeys`: the per-browser tag keys predate URL/preset filters.
pub fn is_legacy_tag_filter_key(key: &str) -> bool {
    matches!(key, "tags" | "tags_match_mode")
}

/// Remove every legacy key this contract knows about, returning what was removed.
pub fn prune_legacy_keys(storage: &mut impl LocalStorage) -> Vec<String> {
    let mut stale = Vec::new();
    if storage.get("tags").is_some() {
        stale.push("tags".to_string());
    }
    if storage.get("tags_match_mode").is_some() {
        stale.push("tags_match_mode".to_string());
    }
    for key in stale.clone() {
        storage.remove(&key);
    }
    stale
}

/// Serialize the settings as a JSON object (used by the cookie mirror in ADR-13).
pub fn settings_json(settings: &UserSettings) -> Value {
    serde_json::json!({
        "timezone": settings.timezone,
        "default_dag_view": settings.default_dag_view,
        "dags_list_display": settings.dags_list_display,
        "dags_list_show_folders": settings.dags_list_show_folders,
        "log_wrap": settings.log_wrap,
        "log_show_timestamp": settings.log_show_timestamp,
        "log_show_source": settings.log_show_source,
        "log_show_log_level": settings.log_show_log_level,
        "version_indicator_display_mode": settings.version_indicator_display_mode,
        "collapsed_ui_alerts": settings.collapsed_ui_alerts,
        "show_all_dependencies": settings.show_all_dependencies,
        "default_graph_direction": settings.default_graph_direction,
        "default_task_groups_expanded": settings.default_task_groups_expanded,
        "clear_run_default_options": settings.clear_run_default_options,
        "clear_task_instance_default_options": settings.clear_task_instance_default_options,
        "clear_prevent_running_task": settings.clear_prevent_running_task,
        "clear_keep_task_state": settings.clear_keep_task_state,
        "mark_task_instance_default_options": settings.mark_task_instance_default_options,
        "default_task_instance_tab": settings.default_task_instance_tab,
        "default_landing_page": settings.default_landing_page,
        "default_match_anywhere": settings.default_match_anywhere,
        "dags_list_show_recent_tasks": settings.dags_list_show_recent_tasks,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn contract_has_exactly_22_keys() {
        assert_eq!(StorageKey::ALL.len(), 22);
        let mut names: Vec<String> = StorageKey::ALL.iter().map(|key| key.to_string()).collect();
        names.sort();
        names.dedup();
        assert_eq!(names.len(), 22);
    }

    #[test]
    fn defaults_match_upstream() {
        assert_eq!(
            StorageKey::DefaultLandingPage.default_value(),
            StorageDefault::Text("dashboard")
        );
        assert_eq!(
            StorageKey::DagsListDisplay.default_value(),
            StorageDefault::Text("card")
        );
        assert_eq!(
            StorageKey::DefaultGraphDirection.default_value(),
            StorageDefault::Text("RIGHT")
        );
        assert_eq!(
            StorageKey::ClearRunDefaultOptions.default_value(),
            StorageDefault::List(&["existingTasks"])
        );
        assert_eq!(
            StorageKey::ClearTaskInstanceDefaultOptions.default_value(),
            StorageDefault::List(&["downstream"])
        );
        assert_eq!(
            StorageKey::LogWrap.default_value(),
            StorageDefault::ConfigBool("default_wrap")
        );
    }

    #[test]
    fn load_uses_defaults_for_absent_and_broken_values() {
        let mut storage = MemoryStorage::new();
        storage.insert("default_landing_page", "\"dags\"");
        storage.insert("log_wrap", "not json");
        storage.insert("clear_run_default_options", "[\"onlyFailed\"]");
        let settings = UserSettings::load(&storage, DynamicDefaults::new("Europe/Lisbon", true));
        assert_eq!(settings.default_landing_page, "dags");
        assert!(settings.lands_on_dags());
        assert!(settings.log_wrap, "broken JSON keeps the runtime default");
        assert_eq!(settings.clear_run_default_options, ["onlyFailed"]);
        assert_eq!(settings.timezone, "Europe/Lisbon");
        assert_eq!(settings.default_graph_direction, "RIGHT");
    }

    #[test]
    fn load_reads_usehooks_json_encoding() {
        let mut storage = MemoryStorage::new();
        storage.insert("dags_list_display", "\"table\"");
        storage.insert("log_show_source", "true");
        storage.insert("mark_task_instance_default_options", "[]");
        let settings = UserSettings::load(&storage, DynamicDefaults::new("UTC", false));
        assert!(settings.dags_list_is_table());
        assert!(settings.log_show_source);
        assert!(settings.mark_task_instance_default_options.is_empty());
    }

    #[test]
    fn write_round_trips_through_json() {
        let mut storage = MemoryStorage::new();
        write(&mut storage, StorageKey::DefaultLandingPage, &"dags").unwrap();
        assert_eq!(storage.get("default_landing_page"), Some("\"dags\"".into()));
        assert_eq!(
            read::<String>(&storage, StorageKey::DefaultLandingPage),
            Some("dags".into())
        );
        write_key(&mut storage, "direction-canary", &"LEFT").unwrap();
        assert_eq!(storage.get("direction-canary"), Some("\"LEFT\"".into()));
        assert_eq!(
            read_key::<String>(&storage, "direction-canary"),
            Some("LEFT".into())
        );
    }

    #[test]
    fn task_instance_tab_paths_match_upstream() {
        assert_eq!(task_instance_default_path("logs"), "");
        assert_eq!(task_instance_default_path("xcom"), "xcom");
        assert_eq!(task_instance_default_path("task_state_store"), "");
    }

    #[test]
    fn scoped_keys_match_upstream_builders() {
        assert_eq!(dag_runs_limit_key("canary"), "dag_runs_limit-canary");
        assert_eq!(direction_key("canary"), "direction-canary");
        assert_eq!(open_groups_key("canary"), "canary/open-groups");
        assert_eq!(all_groups_key("canary"), "canary/all-groups");
        assert_eq!(
            column_visibility_key("common:dagRun"),
            "dataTable:common:dagRun:columnVisibility"
        );
        assert_eq!(table_sort_key("/dags"), "dags-table-sort");
        assert_eq!(table_sort_key("/dags/canary"), "dags-canary-table-sort");
        assert_eq!(preset_filters_key("/pools"), "pools-preset-filters");
        assert_eq!(
            preset_filters_default_key("/pools"),
            "pools-preset-filters-default"
        );
        assert_eq!(advanced_search_key("dag_id"), "advanced_search-dag_id");
    }

    #[test]
    fn prune_removes_the_two_legacy_tag_keys() {
        let mut storage = MemoryStorage::new();
        storage.insert("tags", "[\"x\"]");
        storage.insert("tags_match_mode", "\"all\"");
        storage.insert("timezone", "\"UTC\"");
        let removed = prune_legacy_keys(&mut storage);
        assert_eq!(removed, ["tags", "tags_match_mode"]);
        assert_eq!(storage.get("timezone"), Some("\"UTC\"".into()));
        assert!(is_legacy_dependency_key("dependencies-canary"));
        assert!(!is_legacy_dependency_key("direction-canary"));
        assert!(is_legacy_tag_filter_key("tags"));
    }

    #[test]
    fn settings_json_has_every_key() {
        let settings =
            UserSettings::load(&MemoryStorage::new(), DynamicDefaults::new("UTC", false));
        let value = settings_json(&settings);
        assert_eq!(value.as_object().unwrap().len(), 22);
    }
}
