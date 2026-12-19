//! `/jobs`: the scheduler/triggerer/dag-processor job table.
//!
//! Ports `pages/Jobs.tsx`: sortable columns, the six `FilterBar` filters from
//! `constants/filterConfigs.tsx`, URL-backed pagination and sorting, state badges and `Time`
//! cells. With `core.multi_team` on, the Team column follows the job type and the `teams` filter
//! comes last.

#[cfg(all(feature = "web", target_arch = "wasm32"))]
use airflow_ui_api::LocalStorage;
use airflow_ui_api::{MemoryStorage, QueryKey, TableState};
use airflow_ui_kit::TableUrlState;
use airflow_ui_kit::filters::{
    PresetSave, apply_filter_values, delete_preset, read_filter_values, save_preset, toggle_default,
};
#[cfg(all(feature = "web", target_arch = "wasm32"))]
use airflow_ui_kit::filters::{
    load_default_preset, load_presets, store_default_preset, store_presets,
};
use airflow_ui_kit::{
    ApiError, DataTable, DataTableColumn, DataTableRow, FilterBar, FilterConfig, FilterIcon,
    FilterOption, FilterValues, PresetFilter, PresetFiltersMenu, PresetLabels, StateBadge,
    TaskState, Time,
};
use dioxus::document::Title;
use dioxus::prelude::*;

use crate::data::QueryKey as CacheKey;
use crate::data::config::use_config;
use crate::data::error::QueryError;
use crate::data::hooks::{QueryOptions, use_query};
use crate::shell::{ShellContext, filter_bar_labels, table_labels, use_shell};

use super::query::{api_query, current_query, push_url, replace_url};
use super::server;

const JOB_OPERATION: &str = "JobServiceGetJobs";
const PAGE_NAME: &str = "/jobs";

/// The page.
#[component]
pub(crate) fn JobsPage() -> Element {
    let shell = use_shell();
    let config = use_config()?;
    let page_size = config
        .data
        .as_ref()
        .map(|config| config.fallback_page_limit.max(1) as usize)
        .unwrap_or(50);
    let instance_name = config
        .data
        .as_ref()
        .map(|config| config.instance_name.clone())
        .unwrap_or_else(|| "Airflow".to_string());
    let title = format!("{} - {instance_name}", shell.t("common", "browse.jobs"));
    let multi_team = config.data.as_ref().is_some_and(|config| config.multi_team);
    let team_options = crate::pages::teams::use_team_options(multi_team)?;

    let mut filters = filter_configs(|namespace, key| shell.t(namespace, key));
    if multi_team {
        filters.push(crate::pages::teams::filter_config(&shell, &team_options));
    }
    let initial_url = use_hook(current_query);
    let initial_table =
        TableUrlState::new(page_size).read(&initial_url, PAGE_NAME, &MemoryStorage::new());
    let initial_values = read_filter_values(&filters, &initial_url);
    let mut table = use_signal(|| initial_table.clone());
    let mut values = use_signal(|| initial_values.clone());
    let mut url = use_signal(|| initial_url.clone());

    let pairs = api_pairs(&table(), &values());
    let key = CacheKey::new(JOB_OPERATION).params(pairs.clone());
    let query_string = api_query(&pairs);
    let jobs = use_query(
        key,
        move || {
            let query = query_string.clone();
            async move {
                server::jobs_page(Some(query))
                    .await
                    .map_err(QueryError::from_server_fn)
            }
        },
        QueryOptions::default(),
    )?;

    let change_table = use_callback(move |next: TableState| {
        table.set(next.clone());
        let mut next_url = url.peek().clone();
        TableUrlState::new(page_size).write(
            &mut next_url,
            &next,
            PAGE_NAME,
            &mut MemoryStorage::new(),
        );
        url.set(next_url.clone());
        replace_url(PAGE_NAME, &next_url);
    });

    let filters_for_change = filters.clone();
    let mut filter_generation = use_signal(|| 0u64);
    let change_filters = use_callback(move |next_values: FilterValues| {
        let next_generation = *filter_generation.peek() + 1;
        filter_generation.set(next_generation);
        let configs = filters_for_change.clone();
        // `useFiltersHandler` debounces filter changes by 100 ms.
        spawn(async move {
            if !next_values.is_empty() {
                debounce().await;
            }
            if *filter_generation.peek() != next_generation {
                return;
            }
            let mut next_table = table();
            next_table.page_index = 0;
            let mut next_url = url.peek().clone();
            apply_filter_values(&mut next_url, &configs, &next_values);
            TableUrlState::new(page_size).write(
                &mut next_url,
                &next_table,
                PAGE_NAME,
                &mut MemoryStorage::new(),
            );
            table.set(next_table);
            values.set(next_values);
            url.set(next_url.clone());
            push_url(PAGE_NAME, &next_url);
        });
    });

    // `PresetFiltersMenu` stores its presets and the pinned default per page in localStorage.
    // SSR renders the empty set; the first client effect loads the browser's copy.
    let mut presets = use_signal(Vec::<PresetFilter>::new);
    let mut default_preset = use_signal(|| Option::<String>::None);
    use_effect(move || {
        #[cfg(all(feature = "web", target_arch = "wasm32"))]
        {
            let storage = browser_storage();
            presets.set(load_presets(&storage, PAGE_NAME));
            default_preset.set(load_default_preset(&storage, PAGE_NAME));
        }
    });
    let save_filter_preset = use_callback(move |preset: PresetFilter| {
        let mut next = presets();
        let current = url.peek().clone();
        if save_preset(&mut next, &preset.name, &current) == PresetSave::Saved {
            presets.set(next.clone());
            #[cfg(all(feature = "web", target_arch = "wasm32"))]
            store_presets(&mut browser_storage(), PAGE_NAME, &next);
        }
    });
    let filters_for_preset = filters.clone();
    let apply_filter_preset = use_callback(move |preset: PresetFilter| {
        let next_url = preset.params();
        let next_table =
            TableUrlState::new(page_size).read(&next_url, PAGE_NAME, &MemoryStorage::new());
        let next_values = read_filter_values(&filters_for_preset, &next_url);
        table.set(next_table);
        values.set(next_values);
        url.set(next_url.clone());
        push_url(PAGE_NAME, &next_url);
    });
    let delete_filter_preset = use_callback(move |name: String| {
        let mut next = presets();
        let next_default = delete_preset(&mut next, default_preset.peek().as_deref(), &name);
        presets.set(next.clone());
        default_preset.set(next_default.clone());
        #[cfg(all(feature = "web", target_arch = "wasm32"))]
        {
            let mut storage = browser_storage();
            store_presets(&mut storage, PAGE_NAME, &next);
            store_default_preset(&mut storage, PAGE_NAME, next_default.as_deref());
        }
    });
    let toggle_filter_preset_default = use_callback(move |name: String| {
        let next = toggle_default(default_preset.peek().as_deref(), &name);
        default_preset.set(next.clone());
        #[cfg(all(feature = "web", target_arch = "wasm32"))]
        store_default_preset(&mut browser_storage(), PAGE_NAME, next.as_deref());
    });

    let is_loading = jobs.is_loading();
    let data = jobs.data.clone().filter(|_| !is_loading);
    let rendered = data
        .clone()
        .unwrap_or(airflow_ui_api::dto::admin::JobCollection {
            jobs: Vec::new(),
            total_entries: 0,
        });
    let timezone = shell.timezone();
    let rows: Vec<DataTableRow> = rendered
        .jobs
        .iter()
        .map(|job| {
            let mut cells = vec![
                rsx! { "{job.id}" },
                rsx! { "{empty(&job.job_type)}" },
            ];
            if multi_team {
                cells.push(rsx! {
                    div { style: "display:flex;gap:var(--chakra-spacing-2);flex-wrap:wrap",
                        for team in &job.team_names {
                            crate::pages::teams::TeamName { team_name: Some(team.clone()) }
                        }
                    }
                });
            }
            cells.extend([
                state_cell(shell, job.state.as_deref()),
                rsx! { "{empty(&job.hostname)}" },
                rsx! { Time { datetime: job.start_date.clone(), timezone: timezone.clone() } },
                rsx! { Time { datetime: job.end_date.clone(), timezone: timezone.clone() } },
                rsx! { Time { datetime: job.latest_heartbeat.clone(), timezone: timezone.clone() } },
                rsx! { "{empty(&job.executor_class)}" },
                rsx! { "{empty(&job.unixname)}" },
            ]);
            DataTableRow::new(job.id.to_string(), cells)
        })
        .collect();
    let total = data.as_ref().map(|data| data.total_entries.max(0) as usize);
    let error = jobs.error.clone().map(|error| ApiError {
        status: error.status.unwrap_or(0),
        message: error.message,
        detail: None,
    });
    let model = shell.t_args(
        "admin",
        "jobs.job",
        &airflow_ui_i18n::TranslateArgs::new().count(0.0),
    );
    let model_no_count = shell.t("admin", "jobs.job_other");
    let model_for_count = {
        Callback::new(move |count: usize| {
            shell.t_args(
                "admin",
                "jobs.job",
                &airflow_ui_i18n::TranslateArgs::new().count(count as f64),
            )
        })
    };

    rsx! {
        Title { "{title}" }
        style { dangerous_inner_html: super::ADMIN_CSS }
        // `<Box p={2}>` around the DataTable.
        div { style: "padding: var(--chakra-spacing-2)",
            DataTable {
                columns: columns(shell, multi_team),
                rows,
                model_name: model,
                model_name_for_count: Some(model_for_count),
                model_name_no_count: Some(model_no_count),
                state: Some(table()),
                on_state_change: move |next| change_table.call(next),
                total,
                is_loading,
                error_message: error.map(|error| rsx! { airflow_ui_kit::ErrorAlert { error } }),
                filter_actions: rsx! {
                    FilterBar {
                        configs: filters.clone(),
                        initial_values: values(),
                        on_filters_change: move |values| change_filters.call(values),
                        timezone: shell.timezone(),
                        labels: filter_bar_labels(&shell),
                        preset_filters: rsx! {
                            PresetFiltersMenu {
                                presets: presets(),
                                default_preset: default_preset(),
                                current: url(),
                                labels: PresetLabels::default(),
                                on_save: move |preset| save_filter_preset.call(preset),
                                on_apply: move |preset| apply_filter_preset.call(preset),
                                on_delete: move |name| delete_filter_preset.call(name),
                                on_toggle_default: move |name| toggle_filter_preset_default.call(name),
                            }
                        },
                    }
                },
                labels: table_labels(&shell),
            }
        }
    }
}

fn columns(shell: ShellContext, multi_team: bool) -> Vec<DataTableColumn> {
    let mut columns = vec![
        DataTableColumn::text("id", shell.t("admin", "jobs.columns.id")),
        DataTableColumn::text("job_type", shell.t("admin", "jobs.columns.jobType")),
    ];
    if multi_team {
        columns.push(
            DataTableColumn::text("team_names", shell.t("common", "dagDetails.team"))
                .not_sortable(),
        );
    }
    columns.extend([
        DataTableColumn::text("state", shell.t("common", "state")),
        DataTableColumn::text("hostname", shell.t("admin", "jobs.columns.hostname")),
        DataTableColumn::text("start_date", shell.t("common", "startDate")),
        DataTableColumn::text("end_date", shell.t("common", "endDate")),
        DataTableColumn::text(
            "latest_heartbeat",
            shell.t("admin", "jobs.columns.latestHeartbeat"),
        ),
        DataTableColumn::text(
            "executor_class",
            shell.t("admin", "jobs.columns.executorClass"),
        ),
        DataTableColumn::text("unixname", shell.t("admin", "jobs.columns.unixname")),
    ]);
    columns
}

fn state_cell(shell: ShellContext, state: Option<&str>) -> Element {
    let Some(state) = state else {
        return rsx! {};
    };
    let label = shell.t("common", &format!("states.{state}"));
    rsx! {
        StateBadge { state: TaskState::from_api(state), "{label}" }
    }
}

fn empty(value: &Option<String>) -> &str {
    value.as_deref().unwrap_or_default()
}

/// The six filters of `pages/Jobs.tsx:111-118` in that order.
fn filter_configs(translate: impl Fn(&str, &str) -> String) -> Vec<FilterConfig> {
    vec![
        FilterConfig::select(
            QueryKey::JobState,
            translate("common", "state"),
            vec![
                FilterOption::new(translate("common", "states.running"), "running"),
                FilterOption::new(translate("common", "states.success"), "success"),
                FilterOption::new(translate("common", "states.restarting"), "restarting"),
                FilterOption::new(translate("common", "states.failed"), "failed"),
            ],
        )
        .with_icon(FilterIcon::CheckCircle),
        FilterConfig::select(
            QueryKey::JobType,
            translate("admin", "jobs.columns.jobType"),
            vec![
                FilterOption::new(
                    translate("admin", "jobs.filters.schedulerJob"),
                    "SchedulerJob",
                ),
                FilterOption::new(
                    translate("admin", "jobs.filters.triggererJob"),
                    "TriggererJob",
                ),
                FilterOption::new(
                    translate("admin", "jobs.filters.dagProcessorJob"),
                    "DagProcessorJob",
                ),
            ],
        ),
        FilterConfig::text(
            QueryKey::Hostname,
            translate("admin", "jobs.columns.hostname"),
        )
        .without_hotkey(),
        FilterConfig::text(
            QueryKey::ExecutorClass,
            translate("admin", "jobs.columns.executorClass"),
        )
        .without_hotkey(),
        FilterConfig::date_range(
            QueryKey::StartDateRange,
            translate("common", "startDate"),
            QueryKey::StartDateGte,
            QueryKey::StartDateLte,
        )
        .with_icon(FilterIcon::DateRange),
        FilterConfig::date_range(
            QueryKey::EndDateRange,
            translate("common", "endDate"),
            QueryKey::EndDateGte,
            QueryKey::EndDateLte,
        )
        .with_icon(FilterIcon::DateRange),
    ]
}

/// The `/ui/api/admin/jobs` query and its cache key parameters.
fn api_pairs(table: &TableState, values: &FilterValues) -> Vec<(String, String)> {
    let mut pairs = vec![
        ("limit".to_string(), table.page_size.to_string()),
        (
            "offset".to_string(),
            table.page_index.saturating_mul(table.page_size).to_string(),
        ),
    ];
    for sort in &table.sorting {
        pairs.push((
            "order_by".to_string(),
            format!("{}{}", if sort.desc { "-" } else { "" }, sort.id),
        ));
    }
    for (key, value) in values.iter() {
        match value {
            airflow_ui_kit::FilterValue::Text(text) => {
                pairs.push((key.as_str().to_string(), text.clone()));
            }
            airflow_ui_kit::FilterValue::DateRange(range) => {
                let start = start_key(key);
                let end = end_key(key);
                if let (Some(start), Some(end)) = (start, end) {
                    if let Some(value) = range.start_date.as_ref().filter(|value| !value.is_empty())
                    {
                        pairs.push((start.as_str().to_string(), value.clone()));
                    }
                    if let Some(value) = range.end_date.as_ref().filter(|value| !value.is_empty()) {
                        pairs.push((end.as_str().to_string(), value.clone()));
                    }
                }
            }
            airflow_ui_kit::FilterValue::MultiSelect(values) => {
                for value in values.iter().filter(|value| !value.is_empty()) {
                    pairs.push((key.as_str().to_string(), value.clone()));
                }
            }
            _ => {}
        }
    }
    pairs
}

fn start_key(key: QueryKey) -> Option<QueryKey> {
    match key {
        QueryKey::StartDateRange => Some(QueryKey::StartDateGte),
        QueryKey::EndDateRange => Some(QueryKey::EndDateGte),
        _ => None,
    }
}

fn end_key(key: QueryKey) -> Option<QueryKey> {
    match key {
        QueryKey::StartDateRange => Some(QueryKey::StartDateLte),
        QueryKey::EndDateRange => Some(QueryKey::EndDateLte),
        _ => None,
    }
}

#[cfg(all(feature = "web", target_arch = "wasm32"))]
fn browser_storage() -> impl LocalStorage {
    struct BrowserStorage;

    impl LocalStorage for BrowserStorage {
        fn get(&self, key: &str) -> Option<String> {
            web_sys::window()?
                .local_storage()
                .ok()
                .flatten()?
                .get_item(key)
                .ok()
                .flatten()
        }

        fn set(&mut self, key: &str, value: &str) {
            if let Some(storage) =
                web_sys::window().and_then(|window| window.local_storage().ok().flatten())
            {
                let _ = storage.set_item(key, value);
            }
        }

        fn remove(&mut self, key: &str) {
            if let Some(storage) =
                web_sys::window().and_then(|window| window.local_storage().ok().flatten())
            {
                let _ = storage.remove_item(key);
            }
        }
    }

    BrowserStorage
}

#[cfg(all(feature = "web", target_arch = "wasm32"))]
async fn debounce() {
    gloo_timers::future::TimeoutFuture::new(100).await;
}

#[cfg(not(all(feature = "web", target_arch = "wasm32")))]
async fn debounce() {}

#[cfg(test)]
mod tests {
    use super::*;
    use airflow_ui_api::{QueryKey as UrlKey, Sort};

    fn state() -> TableState {
        TableState {
            page_index: 1,
            page_size: 25,
            cursor: None,
            sorting: vec![Sort {
                id: "latest_heartbeat".into(),
                desc: true,
            }],
        }
    }

    #[test]
    fn the_api_query_carries_pagination_sorting_and_filters() {
        let values = FilterValues::from_entries([
            (
                QueryKey::JobState,
                airflow_ui_kit::FilterValue::text("running"),
            ),
            (
                QueryKey::JobType,
                airflow_ui_kit::FilterValue::text("SchedulerJob"),
            ),
            (
                QueryKey::Hostname,
                airflow_ui_kit::FilterValue::text("worker-1"),
            ),
            (
                QueryKey::StartDateRange,
                airflow_ui_kit::FilterValue::DateRange(airflow_ui_kit::DateRangeValue::new(
                    Some("2026-01-01T00:00:00Z".into()),
                    Some("2026-01-02T00:00:00Z".into()),
                )),
            ),
        ]);
        let pairs = api_pairs(&state(), &values);
        assert!(pairs.contains(&("limit".into(), "25".into())));
        assert!(pairs.contains(&("offset".into(), "25".into())));
        assert!(pairs.contains(&("order_by".into(), "-latest_heartbeat".into())));
        assert!(pairs.contains(&("job_state".into(), "running".into())));
        assert!(pairs.contains(&("job_type".into(), "SchedulerJob".into())));
        assert!(pairs.contains(&("hostname".into(), "worker-1".into())));
        assert!(pairs.contains(&("start_date_gte".into(), "2026-01-01T00:00:00Z".into())));
        assert!(pairs.contains(&("start_date_lte".into(), "2026-01-02T00:00:00Z".into())));
    }

    #[test]
    fn the_six_filters_keep_the_reference_order() {
        let configs = filter_configs(|_, key| key.to_string());
        assert_eq!(
            configs.iter().map(|config| config.key).collect::<Vec<_>>(),
            [
                QueryKey::JobState,
                QueryKey::JobType,
                QueryKey::Hostname,
                QueryKey::ExecutorClass,
                QueryKey::StartDateRange,
                QueryKey::EndDateRange,
            ]
        );
        assert_eq!(configs[0].filter_type, airflow_ui_kit::FilterType::Select);
        assert_eq!(
            configs[4].filter_type,
            airflow_ui_kit::FilterType::DateRange
        );
    }

    #[test]
    fn writes_the_react_table_keys() {
        let mut params = current_query();
        let table = state();
        TableUrlState::new(50).write(&mut params, &table, PAGE_NAME, &mut MemoryStorage::new());
        assert_eq!(params.get(UrlKey::Offset), Some("1"));
        assert_eq!(params.get(UrlKey::Limit), Some("25"));
        assert_eq!(params.get_all(UrlKey::Sort), ["-latest_heartbeat"]);
    }
}
