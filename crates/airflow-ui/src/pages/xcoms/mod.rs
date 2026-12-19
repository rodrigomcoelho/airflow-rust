//! `/xcoms`: the global XCom list (RT-30).
//!
//! Ports the shared `pages/XCom/*` of Apache Airflow 3.4.0 in its global shape: the table columns
//! Key, Dag, Run ID, Run After, Task, Map Index, Timestamp, Value and the edit/delete actions
//! (`XCom.tsx:64-180`), the filter bar of `XComFilters.tsx`, URL-backed sorting and pagination,
//! and the expand/collapse pair for the value cells. The page has no Add button: the reference
//! only offers it inside a task instance.
//!
//! The read is `GET /api/v2/dags/~/dagRuns/~/taskInstances/~/xcomEntries` through
//! `/ui/api/xcoms` (native `airflow-api-core::ui::xcoms`, ADR-118). The task-instance XCom tab
//! (RT-16) still reads the same route scoped to its instance and shares this unit's components.
//!
//! Stand-ins inherited from RT-16: the expanded JSON value is a pretty-printed text block instead
//! of the Monaco tree, clipboard writes use the browser API, and the filter pills use the kit's
//! nearest icon (no Dag/task glyphs yet). With `core.multi_team` on, the global list shows the
//! Team column after the Dag column and the `teams` filter after the Dag display name.

pub(crate) mod fns;
mod query;
pub(crate) mod shared;

use airflow_ui_api::{QueryKey, QueryParams, TableState};
use airflow_ui_i18n::TranslateArgs;
use airflow_ui_kit::filters::{FilterValues, apply_filter_values, read_filter_values};
use airflow_ui_kit::{
    ApiError, Button, ButtonSize, ButtonVariant, DataTable, DataTableColumn, DataTableRow,
    ErrorAlert, Palette, Time, TruncatedText,
};
use dioxus::document::Title;
use dioxus::prelude::*;

use crate::Route;
use crate::data::QueryKey as CacheKey;
use crate::data::config::use_config;
use crate::data::error::QueryError;
use crate::data::hooks::{QueryOptions, use_query};
use crate::data::server_fns::task_instance::{self as server, TASK_INSTANCE_XCOM};
use crate::pages::browse::{
    BrowseFilterBar, api_query, current_query, debounce, list_url_state, push_url, replace_url,
    write_table,
};
use crate::shell::{table_labels, use_shell};

use shared::{
    DeleteXComButton, XComEditor, XComModal, XComValue, compress_icon, edit_icon, expand_icon,
    trash_icon,
};

pub(crate) const OWNED_PREFIXES: &[&str] = &["/xcoms"];
pub(crate) const OWNED_ROUTES: &[&str] = &[];

pub(crate) fn page(route: &Route) -> Option<Element> {
    match route {
        Route::XComs {} => Some(rsx! { XComsPage {} }),
        _ => None,
    }
}

const XCOMS_CSS: &str = include_str!("xcoms.css");
const PAGE_NAME: &str = "/xcoms";

/// The page.
#[component]
pub(crate) fn XComsPage() -> Element {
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
    let title = format!("{} - {instance_name}", shell.t("common", "browse.xcoms"));
    let multi_team = config.data.as_ref().is_some_and(|config| config.multi_team);
    let team_options = crate::pages::teams::use_team_options(multi_team)?;

    let mut filters = query::filter_configs(|namespace, key| shell.t(namespace, key));
    if multi_team {
        let team = crate::pages::teams::filter_config(&shell, &team_options);
        let position = filters
            .iter()
            .position(|config| config.key == QueryKey::DagDisplayNamePattern)
            .map(|index| index + 1)
            .unwrap_or(filters.len());
        filters.insert(position, team);
    }
    let initial_url = use_hook(current_query);
    let mut table = use_signal(|| list_url_state(&initial_url, page_size, PAGE_NAME));
    let mut values = use_signal(|| read_filter_values(&filters, &initial_url));
    let mut advanced = use_signal(|| query::read_advanced(&initial_url));
    let mut url = use_signal(|| initial_url.clone());
    // `useDisclosure`: the page-level expand/collapse of every value cell starts collapsed.
    let mut open = use_signal(|| false);
    let mut editor = use_signal(|| Option::<Editing>::None);
    let mut deleting = use_signal(|| Option::<server::TaskXComEntry>::None);

    let mut pairs = query::api_pairs(&table(), &values(), &advanced());
    pairs.extend(crate::pages::teams::pairs(&values()));
    let key = CacheKey::new(TASK_INSTANCE_XCOM).params(pairs.clone());
    let query_string = api_query(&pairs);
    let entries = use_query(
        key,
        move || {
            let query = query_string.clone();
            async move {
                fns::xcoms(Some(query))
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

    let mut advanced_for_change = advanced;
    let change_advanced = use_callback(move |(key, enabled): (QueryKey, bool)| {
        let mut next = advanced_for_change();
        match next.iter_mut().find(|(candidate, _)| *candidate == key) {
            Some(entry) => entry.1 = enabled,
            None => next.push((key, enabled)),
        }
        advanced_for_change.set(next);
        let mut next_url = url.peek().clone();
        next_url.set_advanced_search(key.as_str(), enabled);
        url.set(next_url.clone());
        push_url(PAGE_NAME, &next_url);
    });

    let filters_for_preset = filters.clone();
    let apply_filter_preset = use_callback(move |params: QueryParams| {
        table.set(list_url_state(&params, page_size, PAGE_NAME));
        values.set(read_filter_values(&filters_for_preset, &params));
        advanced.set(query::read_advanced(&params));
        url.set(params.clone());
        push_url(PAGE_NAME, &params);
    });

    let is_loading = entries.is_loading();
    let data = entries.data.clone().filter(|_| !is_loading);
    let rendered = data.clone().unwrap_or(server::TaskXComCollection {
        xcom_entries: Vec::new(),
        total_entries: 0,
    });
    let total = data.as_ref().map(|data| data.total_entries.max(0) as usize);
    let timezone = shell.timezone();
    let is_open = open();
    let rows: Vec<DataTableRow> = rendered
        .xcom_entries
        .iter()
        .map(|entry| {
            let entry = entry.clone();
            let row_id = format!(
                "{}/{}/{}/{}/{}",
                entry.dag_id, entry.run_id, entry.task_id, entry.map_index, entry.key
            );
            let dag_href = format!("/dags/{}", entry.dag_id);
            let run_href = format!("/dags/{}/runs/{}", entry.dag_id, entry.run_id);
            let task_href = task_instance_href(&entry);
            let edit_entry = entry.clone();
            let delete_entry = entry.clone();
            let edit_label = shell.t("browse", "xcom.edit.title");
            let delete_label = shell.t("browse", "xcom.delete.title");
            let mut cells = vec![
                rsx! { "{entry.key}" },
                rsx! {
                    a { class: "xcoms-link xcoms-link--strong", href: airflow_ui_api::with_base(&dag_href), "{entry.dag_display_name}" }
                },
            ];
            if multi_team {
                cells.push(rsx! {
                    crate::pages::teams::TeamName { team_name: entry.team_name.clone() }
                });
            }
            cells.extend([
                rsx! {
                    a { class: "xcoms-link xcoms-link--strong", href: airflow_ui_api::with_base(&run_href),
                        TruncatedText { text: entry.run_id.clone() }
                    }
                },
                rsx! {
                    a { class: "xcoms-link xcoms-link--strong", href: airflow_ui_api::with_base(&run_href),
                        Time { datetime: entry.run_after.clone(), timezone: timezone.clone() }
                    }
                },
                rsx! {
                    a { class: "xcoms-link xcoms-link--strong", href: airflow_ui_api::with_base(&task_href),
                        TruncatedText { text: entry.task_display_name.clone() }
                    }
                },
                rsx! { "{entry.map_index}" },
                rsx! { Time { datetime: entry.timestamp.clone(), timezone: timezone.clone() } },
                rsx! {
                    XComValue {
                        dag_id: entry.dag_id.clone(),
                        run_id: entry.run_id.clone(),
                        task_id: entry.task_id.clone(),
                        map_index: entry.map_index,
                        xcom_key: entry.key.clone(),
                        open: is_open,
                        preview: true,
                    }
                },
                rsx! {
                    div { class: "ti-row-actions",
                        Button {
                            variant: ButtonVariant::Ghost,
                            class: "airflow-icon-button",
                            aria_label: edit_label.clone(),
                            title: edit_label,
                            onclick: move |_| {
                                editor.set(Some(Editing {
                                    dag_id: edit_entry.dag_id.clone(),
                                    run_id: edit_entry.run_id.clone(),
                                    task_id: edit_entry.task_id.clone(),
                                    editor: XComEditor::edit(&edit_entry),
                                }));
                            },
                            {edit_icon()}
                        }
                        Button {
                            variant: ButtonVariant::Ghost,
                            palette: Palette::Danger,
                            class: "airflow-icon-button",
                            aria_label: delete_label.clone(),
                            title: delete_label,
                            onclick: move |_| deleting.set(Some(delete_entry.clone())),
                            {trash_icon()}
                        }
                    }
                },
            ]);
            DataTableRow::new(row_id, cells)
        })
        .collect();
    let error = entries.error.clone().map(|error| ApiError {
        status: error.status.unwrap_or(0),
        message: error.message,
        detail: None,
    });
    let model_for_count = Callback::new(move |count: usize| {
        shell.t_args(
            "browse",
            "xcom.entry",
            &TranslateArgs::new().count(count as f64),
        )
    });
    let has_rows = !rows.is_empty();

    rsx! {
        Title { "{title}" }
        style { dangerous_inner_html: XCOMS_CSS }
            div { class: "xcoms-page",
            DataTable {
                columns: columns(|namespace, key| shell.t(namespace, key), multi_team),
                rows,
                model_name: shell.t("browse", "xcom.entry"),
                storage_model_name: Some("browse:xcom.entry".to_string()),
                model_name_for_count: Some(model_for_count),
                model_name_no_count: Some(shell.t("browse", "xcom.entry_other")),
                state: Some(table()),
                on_state_change: move |next| change_table.call(next),
                total,
                is_loading,
                skeleton_count: 5,
                error_message: error.map(|error| rsx! { ErrorAlert { error: Some(error) } }),
                filter_actions: rsx! {
                    BrowseFilterBar {
                        configs: filters.clone(),
                        initial_values: values(),
                        current: url(),
                        path: PAGE_NAME.to_string(),
                        advanced_search: advanced(),
                        on_advanced_search_change: move |(key, enabled)| change_advanced.call((key, enabled)),
                        on_filters_change: move |values| change_filters.call(values),
                        on_apply: move |params| apply_filter_preset.call(params),
                    }
                },
                presentation_actions: has_rows.then(|| rsx! {
                    div { class: "airflow-button-group",
                        Button {
                            size: ButtonSize::Sm,
                            variant: if is_open { ButtonVariant::Solid } else { ButtonVariant::Outline },
                            class: "airflow-icon-button",
                            "data-testid": "expand-all-button",
                            aria_label: shell.t("common", "expandAllExtra"),
                            title: shell.t("common", "expandAllExtra"),
                            onclick: move |_| open.set(true),
                            {expand_icon()}
                        }
                        Button {
                            size: ButtonSize::Sm,
                            variant: if is_open { ButtonVariant::Outline } else { ButtonVariant::Solid },
                            class: "airflow-icon-button",
                            "data-testid": "collapse-all-button",
                            aria_label: shell.t("common", "collapseAllExtra"),
                            title: shell.t("common", "collapseAllExtra"),
                            onclick: move |_| open.set(false),
                            {compress_icon()}
                        }
                    }
                }),
                labels: table_labels(&shell),
            }
            if let Some(editing) = editor() {
                XComModal {
                    dag_id: editing.dag_id,
                    run_id: editing.run_id,
                    task_id: editing.task_id,
                    editor: editing.editor,
                    on_close: move |_| editor.set(None),
                }
            }
            if let Some(entry) = deleting() {
                DeleteXComButton {
                    dag_id: entry.dag_id.clone(),
                    run_id: entry.run_id.clone(),
                    task_id: entry.task_id.clone(),
                    entry,
                    on_close: move |_| deleting.set(None),
                }
            }
            }
    }
}

/// An edit dialog's row coordinates plus the modal's editor state.
#[derive(Clone, Debug, PartialEq)]
struct Editing {
    dag_id: String,
    run_id: String,
    task_id: String,
    editor: XComEditor,
}

/// `getColumns` of `XCom.tsx:64-180` for the global shape: the task-instance columns plus Dag,
/// Run ID, Run After, Task and Map Index, in reference order.
fn columns(translate: impl Fn(&str, &str) -> String, multi_team: bool) -> Vec<DataTableColumn> {
    let mut columns = vec![
        DataTableColumn::text("key", translate("browse", "xcom.columns.key")),
        DataTableColumn::text("dag_id", translate("browse", "xcom.columns.dag")),
    ];
    if multi_team {
        columns.push(
            DataTableColumn::text("team_name", translate("common", "dagDetails.team"))
                .not_sortable(),
        );
    }
    columns.extend([
        DataTableColumn::text("run_id", translate("common", "dagRunId")),
        DataTableColumn::text("run_after", translate("common", "dagRun.runAfter")),
        DataTableColumn::text("task_display_name", translate("common", "task_one")),
        DataTableColumn::text("map_index", translate("common", "mapIndex")),
        DataTableColumn::text("timestamp", translate("browse", "xcom.columns.timestamp")),
        DataTableColumn::text("Value", translate("browse", "xcom.columns.value")).not_sortable(),
        DataTableColumn::text("actions", "")
            .not_sortable()
            .not_hideable(),
    ]);
    columns
}

/// `getTaskInstanceLink`: the mapped path carries the index; an unmapped entry links to the task.
fn task_instance_href(entry: &server::TaskXComEntry) -> String {
    if entry.map_index >= 0 {
        format!(
            "/dags/{}/runs/{}/tasks/{}/mapped/{}",
            entry.dag_id, entry.run_id, entry.task_id, entry.map_index
        )
    } else {
        format!(
            "/dags/{}/runs/{}/tasks/{}",
            entry.dag_id, entry.run_id, entry.task_id
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(map_index: i32) -> server::TaskXComEntry {
        server::TaskXComEntry {
            key: "return_value".into(),
            timestamp: Some("2026-01-15T06:00:08Z".into()),
            logical_date: None,
            map_index,
            task_id: "extract".into(),
            dag_id: "ui_parity_healthy".into(),
            run_id: "scheduled__2026-01-15T06:00:00+00:00".into(),
            dag_display_name: "UI parity healthy".into(),
            task_display_name: "Extract".into(),
            run_after: Some("2026-01-15T06:00:00Z".into()),
            team_name: None,
        }
    }

    #[test]
    fn the_unit_owns_only_the_global_list_url() {
        assert!(crate::route_ownership::owned("/xcoms"));
        assert!(crate::route_ownership::owned("/xcoms/"));
        assert!(!crate::route_ownership::owned("/xcomsx"));
    }

    #[test]
    fn a_mapped_entry_links_to_the_mapped_task_page() {
        assert_eq!(
            task_instance_href(&entry(-1)),
            "/dags/ui_parity_healthy/runs/scheduled__2026-01-15T06:00:00+00:00/tasks/extract"
        );
        assert_eq!(
            task_instance_href(&entry(2)),
            "/dags/ui_parity_healthy/runs/scheduled__2026-01-15T06:00:00+00:00/tasks/extract/mapped/2"
        );
    }

    #[test]
    fn the_columns_keep_the_reference_order_and_sortability() {
        let plain = columns(|_, key| key.to_string(), false);
        let ids: Vec<&str> = plain.iter().map(|column| column.id.as_str()).collect();
        assert_eq!(
            ids,
            [
                "key",
                "dag_id",
                "run_id",
                "run_after",
                "task_display_name",
                "map_index",
                "timestamp",
                "Value",
                "actions",
            ]
        );
        assert!(!plain[7].sortable);
        assert!(!plain[8].sortable);
        assert!(!plain[8].hideable);
        assert!(plain[5].sortable);
        let team = columns(|_, key| key.to_string(), true);
        assert_eq!(
            team.iter().map(|column| column.id.as_str()).collect::<Vec<_>>(),
            [
                "key",
                "dag_id",
                "team_name",
                "run_id",
                "run_after",
                "task_display_name",
                "map_index",
                "timestamp",
                "Value",
                "actions",
            ]
        );
        assert!(!team[2].sortable);
    }
}

#[cfg(all(test, feature = "server"))]
mod server_tests {
    use crate::server::{is_server_fn, test_ssr::get};
    use dioxus::server::axum::http::{Method, StatusCode};

    #[tokio::test]
    async fn ssr_renders_the_global_xcom_table() {
        let (status, content_type, body) = get("/xcoms").await;
        assert_eq!(status, StatusCode::OK);
        assert!(content_type.starts_with("text/html"), "{content_type}");
        assert!(body.contains("<title>XComs - Airflow</title>"), "{body}");
        assert!(
            body.contains(r#"data-testid="data-table-header""#),
            "{body}"
        );
        assert!(body.contains("Add Filter"), "{body}");
        // Without a token the data server function answers 401; the page still renders.
        assert!(body.contains("401"), "{body}");
    }

    #[test]
    fn the_global_xcom_endpoint_is_registered() {
        assert!(is_server_fn(&Method::GET, "/ui/api/xcoms"));
        assert!(!is_server_fn(&Method::POST, "/ui/api/xcoms"));
    }
}
