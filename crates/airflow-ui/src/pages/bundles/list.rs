//! `/dag_bundles`: the Dag bundles list (RT-28).
//!
//! Ports `pages/DagBundles/DagBundles.tsx`: name (link), version, last refreshed (relative, with
//! the absolute time on hover), import errors and the active badge; URL-backed pagination and
//! multi-sort. There is no filter bar upstream; with `core.multi_team` on, the Team column
//! follows the name.
//!
//! Data comes from the native `/ui/api/dag_bundles` server function backed by
//! `airflow-api-core` in process (ADR-118).

use airflow_ui_api::dto::bundles::DagBundleCollection;
use airflow_ui_api::{Sort, TableState};
use airflow_ui_kit::{
    ApiError, DataTable, DataTableColumn, DataTableRow, Time, Tooltip, relative_time,
};
use dioxus::document::Title;
use dioxus::prelude::*;

use super::version::{DagBundleVersion, active_badge, import_error_count};
use super::BUNDLES_CSS;
use crate::data::QueryKey as CacheKey;
use crate::data::config::use_config;
use crate::data::error::QueryError;
use crate::data::hooks::{QueryOptions, use_query};
use crate::data::operations::BUNDLE_LIST;
use crate::data::refresh::RefetchInterval;
use crate::pages::browse::{
    api_query, current_query, list_url_state, replace_url, write_table,
};
use crate::shell::{table_labels, use_shell};

const PAGE_NAME: &str = "/dag_bundles";

/// The page.
#[component]
pub(crate) fn BundlesPage() -> Element {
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
        shell.t("common", "browse.dagBundles")
    );
    let multi_team = config.data.as_ref().is_some_and(|config| config.multi_team);

    let initial_url = use_hook(current_query);
    let mut table = use_signal(|| list_url_state(&initial_url, page_size, PAGE_NAME));
    let mut url = use_signal(|| initial_url.clone());

    let pairs = api_pairs(&table());
    let key = CacheKey::new(BUNDLE_LIST).params(pairs.clone());
    let query_string = api_query(&pairs);
    let interval = config
        .data
        .as_ref()
        .map(|config| config.auto_refresh().dag_bundles())
        .unwrap_or_default();
    let bundles = use_query(
        key,
        move || {
            let query = query_string.clone();
            async move {
                crate::data::server_fns::dag_bundles(Some(query))
                    .await
                    .map_err(QueryError::from_server_fn)
            }
        },
        QueryOptions {
            refetch_interval: interval.map(RefetchInterval::Fixed),
            ..QueryOptions::default()
        },
    )?;

    let change_table = use_callback(move |next: TableState| {
        table.set(next.clone());
        let mut next_url = url.peek().clone();
        write_table(&mut next_url, &next, page_size, PAGE_NAME);
        url.set(next_url.clone());
        replace_url(PAGE_NAME, &next_url);
    });

    let is_loading = bundles.is_loading();
    let data = bundles.data.clone().filter(|_| !is_loading);
    let rendered = data.clone().unwrap_or(DagBundleCollection {
        dag_bundles: Vec::new(),
        total_entries: 0,
    });
    let timezone = shell.timezone();
    let language = shell.language();
    let now = shell.data.read().now();
    let active_label = shell.t("browse", "dagBundles.active");
    let inactive_label = shell.t("browse", "dagBundles.inactive");
    let not_refreshed_yet = shell.t("browse", "dagBundles.notRefreshedYet");
    let not_versioned = shell.t("browse", "dagBundles.notVersioned");
    let never_refreshed = shell.t("browse", "dagBundles.neverRefreshed");
    let rows: Vec<DataTableRow> = rendered
        .dag_bundles
        .iter()
        .map(|bundle| {
            let name = bundle.name.clone();
            let href = format!(
                "/dag_bundles/{}",
                crate::plugins::template::encode_uri_component(&bundle.name)
            );
            let refreshed = bundle.last_refreshed.as_deref().and_then(|value| {
                relative_time(value, now, &language).map(|relative| rsx! {
                    Tooltip {
                        content: rsx! {
                            Time {
                                datetime: Some(value.to_string()),
                                timezone: timezone.clone(),
                                show_tooltip: false,
                            }
                        },
                        p { class: "dag-bundle-text", "{relative}" }
                    }
                })
            });
            let mut cells = vec![
                rsx! {
                    a { class: "dag-bundle-link", href: airflow_ui_api::with_base(&href), "{name}" }
                },
            ];
            if multi_team {
                cells.push(rsx! {
                    crate::pages::teams::TeamName { team_name: bundle.team_name.clone() }
                });
            }
            cells.extend([
                rsx! {
                    DagBundleVersion {
                        bundle_url: bundle.bundle_url.clone(),
                        last_refreshed: bundle.last_refreshed.clone(),
                        version: bundle.version.clone(),
                        not_refreshed_yet: not_refreshed_yet.clone(),
                        not_versioned: not_versioned.clone(),
                    }
                },
                refreshed.unwrap_or_else(|| rsx! {
                    p { class: "dag-bundle-text dag-bundle-muted", "{never_refreshed}" }
                }),
                import_error_count(bundle.import_error_count),
                active_badge(
                    bundle.active,
                    active_label.clone(),
                    inactive_label.clone(),
                ),
            ]);
            DataTableRow::new(bundle.name.clone(), cells)
        })
        .collect();
    let total = data.as_ref().map(|data| data.total_entries.max(0) as usize);
    let error = bundles.error.clone().map(|error| ApiError {
        status: error.status.unwrap_or(0),
        message: error.message,
        detail: None,
    });
    let model = shell.t("common", "dagBundle");
    let model_for_count = {
        Callback::new(move |count: usize| {
            shell.t_args(
                "common",
                "dagBundle",
                &airflow_ui_i18n::TranslateArgs::new().count(count as f64),
            )
        })
    };
    let plural_model = shell.t("common", "dagBundle_other");

    rsx! {
        Title { "{title}" }
        style { dangerous_inner_html: BUNDLES_CSS }
        div { style: "padding: var(--chakra-spacing-2)",
            DataTable {
                columns: columns(shell, multi_team),
                rows,
                model_name: model,
                model_name_for_count: Some(model_for_count),
                model_name_no_count: Some(plural_model),
                state: Some(table()),
                on_state_change: move |next| change_table.call(next),
                total,
                is_loading,
                error_message: error.map(|error| rsx! { airflow_ui_kit::ErrorAlert { error } }),
                labels: table_labels(&shell),
            }
        }
    }
}

fn columns(shell: crate::shell::ShellContext, multi_team: bool) -> Vec<DataTableColumn> {
    column_defs(|namespace, key| shell.t(namespace, key), multi_team)
}

fn column_defs(translate: impl Fn(&str, &str) -> String, multi_team: bool) -> Vec<DataTableColumn> {
    let mut columns = vec![DataTableColumn::text(
        "name",
        translate("browse", "dagBundles.columns.name"),
    )];
    if multi_team {
        columns.push(
            DataTableColumn::text("team_name", translate("common", "dagDetails.team"))
                .not_sortable(),
        );
    }
    columns.extend([
        DataTableColumn::text("version", translate("browse", "dagBundles.columns.version")),
        DataTableColumn::text(
            "last_refreshed",
            translate("browse", "dagBundles.columns.lastRefreshed"),
        ),
        DataTableColumn::text(
            "import_error_count",
            translate("browse", "dagBundles.columns.importErrors"),
        )
        .not_sortable(),
        DataTableColumn::text("active", translate("browse", "dagBundles.columns.active")),
    ]);
    columns
}

/// The `/ui/api/dag_bundles` query: pagination and the first sort term, like the reference.
fn api_pairs(table: &TableState) -> Vec<(String, String)> {
    let mut pairs = vec![
        ("limit".to_string(), table.page_size.to_string()),
        (
            "offset".to_string(),
            table.page_index.saturating_mul(table.page_size).to_string(),
        ),
    ];
    if let Some(sort) = table.sorting.first() {
        pairs.push(("order_by".to_string(), order_by(sort)));
    }
    pairs
}

/// Upstream sends a one-element `orderBy` and lets the API default to `name`.
fn order_by(sort: &Sort) -> String {
    format!("{}{}", if sort.desc { "-" } else { "" }, sort.id)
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

    #[test]
    fn the_api_query_carries_pagination_and_one_sort_term() {
        let table = TableState {
            page_index: 1,
            page_size: 25,
            cursor: None,
            sorting: vec![Sort {
                id: "last_refreshed".into(),
                desc: true,
            }],
        };
        let pairs = api_pairs(&table);
        assert!(pairs.contains(&("limit".into(), "25".into())));
        assert!(pairs.contains(&("offset".into(), "25".into())));
        assert!(pairs.contains(&("order_by".into(), "-last_refreshed".into())));
        assert_eq!(pairs.len(), 3);
    }

    #[test]
    fn without_a_sort_the_query_uses_the_api_default() {
        let table = TableState {
            page_index: 0,
            page_size: 15,
            cursor: None,
            sorting: Vec::new(),
        };
        let pairs = api_pairs(&table);
        assert!(!pairs.iter().any(|(key, _)| key == "order_by"));
        assert_eq!(PAGE_NAME, "/dag_bundles");
    }

    #[test]
    fn the_five_reference_columns_render_with_their_sort_flags() {
        let columns = column_defs(|_, key| key.to_string(), false);
        assert_eq!(
            columns.iter().map(|column| column.id.as_str()).collect::<Vec<_>>(),
            [
                "name",
                "version",
                "last_refreshed",
                "import_error_count",
                "active",
            ]
        );
        assert!(!columns[3].sortable);
        let team = column_defs(|_, key| key.to_string(), true);
        assert_eq!(
            team.iter().map(|column| column.id.as_str()).collect::<Vec<_>>(),
            [
                "name",
                "team_name",
                "version",
                "last_refreshed",
                "import_error_count",
                "active",
            ]
        );
        assert!(!team[1].sortable);
    }

    #[test]
    fn the_badge_and_count_cells_render_their_states() {
        let html = dioxus_ssr::render_element(rsx! {
            Fixture {
                div {
                    {import_error_count(None)}
                    {import_error_count(Some(0))}
                    {import_error_count(Some(3))}
                    {active_badge(Some(true), "Active".into(), "Inactive".into())}
                    {active_badge(Some(false), "Active".into(), "Inactive".into())}
                }
            }
        });
        assert!(html.contains(">-<"), "{html}");
        assert!(html.contains(">0<"), "{html}");
        assert!(html.contains(">3<"), "{html}");
        assert!(html.contains(">Active<"), "{html}");
        assert!(html.contains(">Inactive<"), "{html}");
        assert!(html.contains("airflow-badge--solid"), "{html}");
    }
}
