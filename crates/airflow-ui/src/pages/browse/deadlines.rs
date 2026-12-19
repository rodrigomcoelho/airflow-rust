//! `/deadlines`: the global deadline list (RT-29).
//!
//! Ports `pages/Deadlines/index.tsx`: the Dag link, the run link, deadline time, the missed/pending
//! badge, the alert name and created-at columns; URL-backed pagination/sorting; and the Dag, deadline
//! time range and status filters from `constants/filterConfigs.tsx`.
//!
//! The page calls `/ui/api/deadlines` (backed by `airflow-api-core`) instead of the UI route
//! `/ui/dags/{dag_id}/dagRuns/{dag_run_id}/deadlines`, which the BFF ports natively. With
//! `core.multi_team` on, the Team column follows the Dag column and the `teams` filter comes last.

use airflow_ui_api::dto::browse::DeadlineCollection;
use airflow_ui_api::{QueryKey, QueryParams, Sort, TableState};
use airflow_ui_kit::filters::{FilterValue, FilterValues, apply_filter_values, read_filter_values};
use airflow_ui_kit::{
    ApiError, Badge, BadgeSize, BadgeVariant, DataTable, DataTableColumn, DataTableRow,
    FilterConfig, FilterIcon, FilterOption, Palette, Time, TruncatedText,
};
use dioxus::document::Title;
use dioxus::prelude::*;

use super::{
    BROWSE_CSS, BrowseFilterBar, api_query, current_query, debounce, list_url_state, push_url,
    replace_url, write_table,
};
use crate::data::QueryKey as CacheKey;
use crate::data::config::use_config;
use crate::data::error::QueryError;
use crate::data::hooks::{QueryOptions, use_query};
use crate::data::operations::DEADLINE_LIST;
use crate::shell::{table_labels, use_shell};

const PAGE_NAME: &str = "/deadlines";

/// The page.
#[component]
pub(crate) fn DeadlinesPage() -> Element {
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
    let title = format!(
        "{} - {instance_name}",
        shell.t("common", "browse.deadlines")
    );
    let multi_team = config.data.as_ref().is_some_and(|config| config.multi_team);
    let team_options = crate::pages::teams::use_team_options(multi_team)?;

    let mut filters = filter_configs(|namespace, key| shell.t(namespace, key));
    if multi_team {
        filters.push(crate::pages::teams::filter_config(&shell, &team_options));
    }
    let initial_url = use_hook(current_query);
    let mut table = use_signal(|| list_url_state(&initial_url, page_size, PAGE_NAME));
    let mut values = use_signal(|| read_filter_values(&filters, &initial_url));
    let mut url = use_signal(|| initial_url.clone());

    let pairs = api_pairs(&table(), &values());
    let key = CacheKey::new(DEADLINE_LIST).params(pairs.clone());
    let query_string = api_query(&pairs);
    let deadlines = use_query(
        key,
        move || {
            let query = query_string.clone();
            async move {
                crate::data::server_fns::deadlines(Some(query))
                    .await
                    .map_err(QueryError::from_server_fn)
            }
        },
        QueryOptions::default(),
    )?;

    let change_table = use_callback(move |next: TableState| {
        table.set(next.clone());
        let mut next_url = url.peek().clone();
        write_table(&mut next_url, &next, page_size, PAGE_NAME);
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
            write_table(&mut next_url, &next_table, page_size, PAGE_NAME);
            table.set(next_table);
            values.set(next_values);
            url.set(next_url.clone());
            push_url(PAGE_NAME, &next_url);
        });
    });

    let filters_for_preset = filters.clone();
    let apply_filter_preset = use_callback(move |params: QueryParams| {
        table.set(list_url_state(&params, page_size, PAGE_NAME));
        values.set(read_filter_values(&filters_for_preset, &params));
        url.set(params.clone());
        push_url(PAGE_NAME, &params);
    });

    let is_loading = deadlines.is_loading();
    let data = deadlines.data.clone().filter(|_| !is_loading);
    let rendered = data.clone().unwrap_or(DeadlineCollection {
        deadlines: Vec::new(),
        total_entries: 0,
    });
    let timezone = shell.timezone();
    let rows: Vec<DataTableRow> = rendered
        .deadlines
        .iter()
        .map(|deadline| {
            let mut cells = vec![
                rsx! {
                    DeadlineLink {
                        href: format!("/dags/{}", deadline.dag_id),
                        text: deadline.dag_id.clone(),
                    }
                },
            ];
            if multi_team {
                cells.push(rsx! {
                    crate::pages::teams::TeamName { team_name: deadline.team_name.clone() }
                });
            }
            cells.extend([
                rsx! {
                    DeadlineLink {
                        href: format!("/dags/{}/runs/{}", deadline.dag_id, deadline.dag_run_id),
                        text: deadline.dag_run_id.clone(),
                    }
                },
                rsx! { Time { datetime: Some(deadline.deadline_time.clone()), timezone: timezone.clone() } },
                status_cell(shell, deadline.missed),
                rsx! { "{deadline.alert_name.clone().unwrap_or_default()}" },
                rsx! { Time { datetime: Some(deadline.created_at.clone()), timezone: timezone.clone() } },
            ]);
            DataTableRow::new(deadline.id.clone(), cells)
        })
        .collect();
    let total = data.as_ref().map(|data| data.total_entries.max(0) as usize);
    let error = deadlines.error.clone().map(|error| ApiError {
        status: error.status.unwrap_or(0),
        message: error.message,
        detail: None,
    });
    let model = shell.t_args(
        "browse",
        "deadlines.deadline",
        &airflow_ui_i18n::TranslateArgs::new().count(0.0),
    );
    let model_no_count = shell.t("browse", "deadlines.deadline_other");
    let model_for_count = {
        Callback::new(move |count: usize| {
            shell.t_args(
                "browse",
                "deadlines.deadline",
                &airflow_ui_i18n::TranslateArgs::new().count(count as f64),
            )
        })
    };

    rsx! {
        Title { "{title}" }
        style { dangerous_inner_html: BROWSE_CSS }
        // `<Box px={2}>` around the DataTable.
        div { style: "padding-inline: var(--chakra-spacing-2)",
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
                    BrowseFilterBar {
                        configs: filters.clone(),
                        initial_values: values(),
                        current: url(),
                        path: PAGE_NAME.to_string(),
                        on_filters_change: move |values| change_filters.call(values),
                        on_apply: move |params| apply_filter_preset.call(params),
                    }
                },
                labels: table_labels(&shell),
            }
        }
    }
}

fn columns(shell: crate::shell::ShellContext, multi_team: bool) -> Vec<DataTableColumn> {
    let mut columns = vec![DataTableColumn::text("dag_id", shell.t("common", "dagId"))];
    if multi_team {
        columns.push(
            DataTableColumn::text("team_name", shell.t("common", "dagDetails.team"))
                .not_sortable(),
        );
    }
    columns.extend([
        DataTableColumn::text("dag_run_id", shell.t("common", "dagRunId")).not_sortable(),
        DataTableColumn::text(
            "deadline_time",
            shell.t("browse", "deadlines.columns.deadlineTime"),
        ),
        DataTableColumn::text("missed", shell.t("browse", "deadlines.columns.status")),
        DataTableColumn::text(
            "alert_name",
            shell.t("browse", "deadlines.columns.alertName"),
        )
        .not_sortable(),
        DataTableColumn::text("created_at", shell.t("common", "table.createdAt")),
    ]);
    columns
}

/// The three filters of `pages/Deadlines/index.tsx:113-117` in that order.
fn filter_configs(translate: impl Fn(&str, &str) -> String) -> Vec<FilterConfig> {
    vec![
        FilterConfig::advanced_text(QueryKey::DagId, translate("common", "dagId")).without_hotkey(),
        FilterConfig::date_range(
            QueryKey::DeadlineTimeRange,
            translate("browse", "deadlines.columns.deadlineTime"),
            QueryKey::DeadlineTimeGte,
            QueryKey::DeadlineTimeLte,
        )
        .with_icon(FilterIcon::DateRange),
        FilterConfig::select(
            QueryKey::Missed,
            translate("browse", "deadlines.filters.status"),
            vec![
                FilterOption::new(
                    translate("browse", "deadlines.filters.statusOptions.pending"),
                    "false",
                ),
                FilterOption::new(
                    translate("browse", "deadlines.filters.statusOptions.missed"),
                    "true",
                ),
            ],
        )
        .with_icon(FilterIcon::CheckCircle),
    ]
}

/// The `/ui/api/deadlines` query and its cache key parameters.
fn api_pairs(table: &TableState, values: &FilterValues) -> Vec<(String, String)> {
    let mut pairs = vec![
        ("limit".to_string(), table.page_size.to_string()),
        (
            "offset".to_string(),
            table.page_index.saturating_mul(table.page_size).to_string(),
        ),
        ("order_by".to_string(), order_by(table)),
    ];
    if let Some(FilterValue::Text(dag_id)) = values.get(QueryKey::DagId)
        && !dag_id.is_empty()
    {
        pairs.push(("dag_id".to_string(), dag_id.clone()));
    }
    if let Some(FilterValue::DateRange(range)) = values.get(QueryKey::DeadlineTimeRange) {
        if let Some(value) = range.start_date.as_ref().filter(|value| !value.is_empty()) {
            pairs.push(("deadline_time_gte".to_string(), value.clone()));
        }
        if let Some(value) = range.end_date.as_ref().filter(|value| !value.is_empty()) {
            pairs.push(("deadline_time_lte".to_string(), value.clone()));
        }
    }
    if let Some(FilterValue::Text(missed)) = values.get(QueryKey::Missed)
        && !missed.is_empty()
    {
        pairs.push(("missed".to_string(), missed.clone()));
    }
    pairs.extend(crate::pages::teams::pairs(values));
    pairs
}

/// Upstream reads only the first sort term and defaults to `-deadline_time`.
fn order_by(table: &TableState) -> String {
    match table.sorting.first() {
        Some(Sort { id, desc }) => format!("{}{id}", if *desc { "-" } else { "" }),
        None => "-deadline_time".to_string(),
    }
}

/// A Dag or run link with the reference's two-line clamped text.
#[component]
fn DeadlineLink(href: String, text: String) -> Element {
    rsx! {
        a { class: "browse-link", href: airflow_ui_api::with_base(&href), TruncatedText { text } }
    }
}

fn status_cell(shell: crate::shell::ShellContext, missed: bool) -> Element {
    let palette = if missed { Palette::Red } else { Palette::Blue };
    let label = if missed {
        shell.t("browse", "deadlines.filters.statusOptions.missed")
    } else {
        shell.t("browse", "deadlines.filters.statusOptions.pending")
    };
    rsx! {
        Badge { palette, variant: BadgeVariant::Solid, size: BadgeSize::Sm, "{label}" }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::shell::model::ShellData;
    use crate::shell::preferences::Bootstrap;

    #[component]
    fn Fixture(children: Element) -> Element {
        use_context_provider(crate::data::QueryClient::new);
        let _ = crate::shell::provide_shell_with(Bootstrap::default(), ShellData::default());
        rsx! { {children} }
    }

    fn state() -> TableState {
        TableState {
            page_index: 1,
            page_size: 25,
            cursor: None,
            sorting: vec![Sort {
                id: "deadline_time".into(),
                desc: true,
            }],
        }
    }

    #[test]
    fn the_api_query_carries_pagination_sorting_and_filters() {
        let values = FilterValues::from_entries([
            (QueryKey::DagId, FilterValue::text("canary")),
            (
                QueryKey::DeadlineTimeRange,
                FilterValue::DateRange(airflow_ui_kit::DateRangeValue::new(
                    Some("2026-01-01T00:00:00Z".into()),
                    Some("2026-01-02T00:00:00Z".into()),
                )),
            ),
            (QueryKey::Missed, FilterValue::text("true")),
        ]);
        let pairs = api_pairs(&state(), &values);
        assert!(pairs.contains(&("limit".into(), "25".into())));
        assert!(pairs.contains(&("offset".into(), "25".into())));
        assert!(pairs.contains(&("order_by".into(), "-deadline_time".into())));
        assert!(pairs.contains(&("dag_id".into(), "canary".into())));
        assert!(pairs.contains(&("deadline_time_gte".into(), "2026-01-01T00:00:00Z".into())));
        assert!(pairs.contains(&("deadline_time_lte".into(), "2026-01-02T00:00:00Z".into())));
        assert!(pairs.contains(&("missed".into(), "true".into())));
    }

    #[test]
    fn the_default_order_is_deadline_time_descending() {
        let mut table = state();
        table.sorting.clear();
        assert_eq!(order_by(&table), "-deadline_time");
    }

    #[test]
    fn the_three_filters_keep_the_reference_order() {
        let configs = filter_configs(|_, key| key.to_string());
        assert_eq!(
            configs.iter().map(|config| config.key).collect::<Vec<_>>(),
            [
                QueryKey::DagId,
                QueryKey::DeadlineTimeRange,
                QueryKey::Missed,
            ]
        );
        assert!(configs[0].supports_advanced_search);
        assert_eq!(
            configs[1].filter_type,
            airflow_ui_kit::FilterType::DateRange
        );
        assert_eq!(configs[2].filter_type, airflow_ui_kit::FilterType::Select);
        assert_eq!(
            configs[2]
                .options
                .iter()
                .map(|option| option.value.as_str())
                .collect::<Vec<_>>(),
            ["false", "true"]
        );
    }

    #[test]
    fn ssr_renders_the_two_links_and_the_status_badge() {
        let html = dioxus_ssr::render_element(rsx! {
            Fixture {
                DeadlineLink { href: "/dags/canary".to_string(), text: "canary".to_string() }
                DeadlineLink {
                    href: "/dags/canary/runs/manual__1".to_string(),
                    text: "manual__1".to_string()
                }
            }
        });
        assert!(html.contains(r#"href="/dags/canary""#), "{html}");
        assert!(
            html.contains(r#"href="/dags/canary/runs/manual__1""#),
            "{html}"
        );
        assert!(html.contains(">canary<"), "{html}");
    }

    #[test]
    fn ssr_renders_the_missed_and_pending_badges() {
        let html = dioxus_ssr::render_element(rsx! {
            Fixture {
                StatusProbe { missed: false }
                StatusProbe { missed: true }
            }
        });
        assert!(html.contains(">Pending<"), "{html}");
        assert!(html.contains(">Missed<"), "{html}");
        assert!(html.contains("airflow-badge--solid"), "{html}");
    }

    #[component]
    fn StatusProbe(missed: bool) -> Element {
        let shell = use_shell();
        status_cell(shell, missed)
    }
}
