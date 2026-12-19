//! The asset partitions tab (`pages/Asset/AssetPartitions/AssetPartitions.tsx`).
//!
//! The tab shows the per-status counts, the filter bar (`partition_key`, `partition_status`) and
//! the sortable table of partition keys with their producer and consumer runs. It polls only while
//! an in-progress key exists in the pattern-filtered counts.

use airflow_ui_api::QueryKey;
use airflow_ui_api::dto::assets::DagRunAssetReference;
use airflow_ui_i18n::TranslateArgs;
use airflow_ui_kit::filters::presets::{
    delete_preset, has_preset_to_save, save_preset, toggle_default,
};
use airflow_ui_kit::filters::{apply_filter_values, read_filter_values};
use airflow_ui_kit::{
    ApiError, BadgeSize, DataTable, DataTableColumn, DataTableRow, ErrorAlert, FilterBar,
    FilterConfig, FilterIcon, FilterOption, PresetFilter, PresetFiltersMenu, StateBadge,
    TableDisplay, TaskState, Time,
};
use dioxus::prelude::*;

use crate::data::config::{use_auto_refresh, use_config};
use crate::data::error::QueryError;
use crate::data::hooks::{QueryOptions, use_query};
use crate::data::refresh::RefetchInterval;
use crate::data::server_fns::asset as asset_api;
use crate::data::server_fns::AssetEventDagRun;
use crate::shell::{filter_bar_labels, table_labels, use_shell};

use super::events::TriggeredRuns;
use super::query::{AssetPartitionsUrlState, current_query, push_url, replace_url};

const PARTITION_STATUSES: [&str; 3] = ["materialized", "in_progress", "failed"];

/// The partitions tab; `path` is the tab's URL, used to read and write the query string.
#[component]
pub(crate) fn AssetPartitionsTab(asset_id: String, path: String) -> Element {
    let shell = use_shell();
    let config = use_config()?;
    let fallback_page_size = config
        .data
        .as_ref()
        .map(|config| config.fallback_page_limit.max(1) as usize)
        .unwrap_or(50);
    let auto_refresh = use_auto_refresh()?;

    let initial_url = use_hook(current_query);
    let initial = AssetPartitionsUrlState::read(&initial_url, fallback_page_size, &path);
    let mut state = use_signal(|| initial.clone());
    let mut url = use_signal(|| initial_url.clone());

    let (key, query_string) = state().api_query(&asset_id);
    let enabled = asset_id.parse::<i32>().is_ok_and(|id| id != 0);
    let refetch_interval = auto_refresh.base().map(|base| {
        RefetchInterval::dynamic(move |data: Option<&airflow_ui_api::dto::assets::AssetPartitionCollection>| {
            data.is_some_and(|data| data.status_counts.in_progress > 0)
                .then_some(base)
        })
    });
    let partitions_query = use_query(
        key,
        move || {
            let query = query_string.clone();
            async move {
                asset_api::asset_partitions(query)
                    .await
                    .map_err(QueryError::from_server_fn)
            }
        },
        QueryOptions {
            refetch_interval,
            enabled,
            ..QueryOptions::default()
        },
    )?;

    let apply = use_callback({
        let path = path.clone();
        move |(next, push): (AssetPartitionsUrlState, bool)| {
            let existing = url.peek().clone();
            let mut next_url = existing;
            next.write(&mut next_url, fallback_page_size, &path);
            url.set(next_url.clone());
            state.set(next.clone());
            if push {
                push_url(&path, &next_url);
            } else {
                replace_url(&path, &next_url);
            }
        }
    });

    let change_table = {
        use_callback(move |table: airflow_ui_api::TableState| {
            let mut next = state();
            next.page_index = table.page_index;
            next.page_size = table.page_size;
            next.sorting = table.sorting;
            apply.call((next, false));
        })
    };

    let filters = filter_configs(&shell);
    let filter_values = read_filter_values(&filters, &url());
    let configs = filters.clone();
    let mut filter_generation = use_signal(|| 0u64);
    let change_filters = {
        let path = path.clone();
        use_callback(move |values: airflow_ui_kit::FilterValues| {
            let next_generation = *filter_generation.peek() + 1;
            filter_generation.set(next_generation);
            let configs = configs.clone();
            let path = path.clone();
            spawn(async move {
                debounce().await;
                if *filter_generation.peek() != next_generation {
                    return;
                }
                let mut next_url = url.peek().clone();
                apply_filter_values(&mut next_url, &configs, &values);
                let mut next = AssetPartitionsUrlState::read(&next_url, fallback_page_size, &path);
                next.page_index = 0;
                apply.call((next, true));
            });
        })
    };

    // Preset filters: the menu is part of the reference filter bar.
    // shortcut: session-only presets, wire them to localStorage with FND-19.
    let mut presets = use_signal(Vec::<PresetFilter>::new);
    let default_preset = use_signal(|| None::<String>);
    let preset_current = url();
    let save = move |preset: PresetFilter| {
        let current = url.peek().clone();
        let mut next = presets();
        save_preset(&mut next, &preset.name, &current);
        presets.set(next);
    };
    let apply_preset = {
        let path = path.clone();
        move |preset: PresetFilter| {
            let next_url = preset.params();
            let next = AssetPartitionsUrlState::read(&next_url, fallback_page_size, &path);
            apply.call((next, true));
        }
    };
    let remove_preset = {
        let mut presets = presets;
        let mut default_preset = default_preset;
        move |name: String| {
            let mut next = presets();
            let next_default = delete_preset(&mut next, default_preset.peek().as_deref(), &name);
            presets.set(next);
            default_preset.set(next_default);
        }
    };
    let pin_preset = {
        let mut default_preset = default_preset;
        let path = path.clone();
        move |name: String| {
            let next = toggle_default(default_preset.peek().as_deref(), &name);
            default_preset.set(next.clone());
            if let Some(preset) = next
                .as_deref()
                .and_then(|name| presets().into_iter().find(|preset| preset.name == name))
                && !has_preset_to_save(&url.peek())
            {
                let next_url = preset.params();
                let next_state = AssetPartitionsUrlState::read(&next_url, fallback_page_size, &path);
                apply.call((next_state, true));
            }
        }
    };

    let data = partitions_query.data.clone();
    let error = partitions_query.error.clone().map(|error| ApiError {
        status: error.status.unwrap_or(0),
        message: error.message.clone(),
        detail: None,
    });
    let timezone = shell.timezone();
    let columns = columns(&shell);
    let rows: Vec<DataTableRow> = data
        .as_ref()
        .map(|data| {
            data.partitions
                .iter()
                .map(|partition| row(partition, &shell, &timezone))
                .collect()
        })
        .unwrap_or_default();
    let total = data
        .as_ref()
        .map(|data| data.total_entries.max(0) as usize)
        .unwrap_or(0);
    let is_loading = partitions_query.is_loading();
    let model = "common:partition".to_string();
    let model_for_count = {
        Callback::new(move |count: usize| {
            shell.t_args("common", "partition", &TranslateArgs::new().count(count as f64))
        })
    };
    let model_no_count = shell.t("common", "partition_other");
    let language = shell.language();
    let counts = PARTITION_STATUSES.map(|status| {
        let count = data
            .as_ref()
            .map(|data| status_count(&data.status_counts, status));
        let count_text = match count {
            Some(count) => airflow_ui_i18n::format_number(&language, count as f64),
            None => " ".to_string(),
        };
        (
            status,
            partition_state(status),
            status_label(&shell, status),
            count_text,
        )
    });
    let labels = table_labels(&shell);
    let filter_labels = filter_bar_labels(&shell);

    rsx! {
        div { class: "asset-partitions-tab",
            if let Some(error) = error {
                ErrorAlert { error: Some(error) }
            }
            div { class: "asset-partitions-counts",
                for (status, state, label, count_text) in counts {
                    div {
                        key: "{status}",
                        class: "asset-partitions-count",
                        "data-testid": "partition-status-{status}",
                        StateBadge {
                            size: BadgeSize::Md,
                            state,
                            children: rsx! { "{count_text}" },
                        }
                        p { class: "asset-partitions-count-label", "{label}" }
                    }
                }
            }
            DataTable {
                columns,
                rows,
                model_name: model,
                model_name_for_count: Some(model_for_count),
                model_name_no_count: Some(model_no_count),
                display_mode: TableDisplay::Table,
                state: state().table_state(),
                on_state_change: move |table| change_table.call(table),
                total: Some(total),
                is_loading,
                hide_row_count_heading: true,
                filter_actions: rsx! {
                    FilterBar {
                        configs: filters.clone(),
                        initial_values: filter_values.clone(),
                        labels: filter_labels,
                        on_filters_change: move |values| change_filters.call(values),
                        preset_filters: rsx! {
                            PresetFiltersMenu {
                                presets: presets(),
                                default_preset: default_preset(),
                                current: preset_current.clone(),
                                on_save: save,
                                on_apply: apply_preset,
                                on_delete: remove_preset,
                                on_toggle_default: pin_preset,
                            }
                        },
                    }
                },
                labels,
            }
        }
    }
}

fn filter_configs(shell: &crate::shell::ShellContext) -> Vec<FilterConfig> {
    vec![
        FilterConfig::text(QueryKey::PartitionKey, shell.t("common", "dagRun.partitionKey"))
            .with_icon(FilterIcon::Search)
            .without_hotkey(),
        FilterConfig::multi_select(
            QueryKey::PartitionStatus,
            shell.t("common", "state"),
            vec![
                FilterOption::new(
                    shell.t("assets", "partitions.status.materialized"),
                    "materialized",
                ),
                FilterOption::new(
                    shell.t("assets", "partitions.status.in_progress"),
                    "in_progress",
                ),
                FilterOption::new(shell.t("common", "states.failed"), "failed"),
            ],
        )
        .with_icon(FilterIcon::CheckCircle),
    ]
}

fn columns(shell: &crate::shell::ShellContext) -> Vec<DataTableColumn> {
    vec![
        DataTableColumn::text("partition_key", shell.t("common", "dagRun.partitionKey")),
        DataTableColumn::text("status", shell.t("common", "state")),
        DataTableColumn::text(
            "last_producer_run",
            shell.t("assets", "partitions.lastProducerRun"),
        ),
        DataTableColumn::text("last_event_timestamp", shell.t("assets", "lastAssetEvent")),
        DataTableColumn::new(
            "consumer_runs",
            rsx! {
                // shortcut: native title tooltip keeps the closed header line box identical to the reference.
                span {
                    title: shell.t("assets", "partitions.consumerRunsHelp"),
                    "{shell.t(\"assets\", \"partitions.consumerRuns\")}"
                }
            },
        )
        .not_sortable(),
    ]
}

fn partition_state(status: &str) -> Option<TaskState> {
    match status {
        "materialized" => Some(TaskState::Success),
        "in_progress" => Some(TaskState::Running),
        "failed" => Some(TaskState::Failed),
        _ => None,
    }
}

fn status_label(shell: &crate::shell::ShellContext, status: &str) -> String {
    match status {
        "materialized" => shell.t("assets", "partitions.status.materialized"),
        "in_progress" => shell.t("assets", "partitions.status.in_progress"),
        "failed" => shell.t("common", "states.failed"),
        _ => status.to_string(),
    }
}

fn status_count(
    counts: &airflow_ui_api::dto::assets::AssetPartitionStatusCounts,
    status: &str,
) -> i64 {
    match status {
        "materialized" => counts.materialized,
        "in_progress" => counts.in_progress,
        "failed" => counts.failed,
        _ => 0,
    }
}

fn run_ref(run: &DagRunAssetReference) -> AssetEventDagRun {
    AssetEventDagRun {
        dag_id: run.dag_id.clone(),
        run_id: run.run_id.clone(),
        state: Some(run.state.clone()),
        logical_date: run.logical_date.clone(),
        triggering: run.triggering,
    }
}

fn row(
    partition: &airflow_ui_api::dto::assets::AssetPartitionResponse,
    shell: &crate::shell::ShellContext,
    timezone: &str,
) -> DataTableRow {
    let status_label = status_label(shell, &partition.status);
    let status_state = partition_state(&partition.status);
    let producer = match &partition.last_producer_run {
        Some(run) => {
            let href = format!(
                "/dags/{}/runs/{}",
                run.dag_id,
                crate::plugins::template::encode_uri_component(&run.run_id)
            );
            rsx! {
                div { class: "asset-partitions-producer",
                    StateBadge { state: TaskState::from_api(&run.state) }
                    a { href: airflow_ui_api::with_base(&href), "{run.dag_id}" }
                }
            }
        }
        None => rsx! {},
    };
    let last_event = partition.last_event_timestamp.clone();
    let consumer_runs: Vec<AssetEventDagRun> = partition
        .consumer_runs
        .iter()
        .map(run_ref)
        .collect();
    DataTableRow::new(
        partition.partition_key.clone(),
        vec![
            rsx! { "{partition.partition_key}" },
            rsx! {
                StateBadge { state: status_state, children: rsx! { "{status_label}" } }
            },
            producer,
            match last_event {
                Some(timestamp) => rsx! {
                    Time {
                        datetime: Some(timestamp),
                        timezone: timezone.to_string(),
                        attributes: vec![Attribute::new("style", "white-space: nowrap", None, false)],
                    }
                },
                None => rsx! {},
            },
            rsx! { TriggeredRuns { runs: consumer_runs } },
        ],
    )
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
    use crate::pages::asset::query::is_partition_status;

    #[test]
    fn the_status_mapping_matches_the_reference() {
        assert_eq!(partition_state("materialized"), Some(TaskState::Success));
        assert_eq!(partition_state("in_progress"), Some(TaskState::Running));
        assert_eq!(partition_state("failed"), Some(TaskState::Failed));
        assert_eq!(partition_state("missing"), None);
        assert!(is_partition_status("materialized"));
        assert!(!is_partition_status("missing"));
    }
}
