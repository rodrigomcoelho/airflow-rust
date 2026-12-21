//! `/connections`: the Airflow 3.4.0 connection list and its forms (RT-24).
//!
//! Ports `pages/Connections/*.tsx`: the searchable table, add/edit/duplicate/delete, bulk delete
//! with the selection bar, and the test button whose visibility follows `[core] test_connection`.
//! The dynamic form metadata comes from `GET /ui/connections/hook_meta`; the data and writes come
//! from `/ui/api/connections*` server functions backed by `airflow-api-core` (ADR-118).
//!
//! Sources, under `apache/airflow@3.4.0`: `pages/Connections/Connections.tsx`,
//! `components/DataTable/*`, `components/SearchBar.tsx`, `queries/useConnectionTypeMeta.ts`,
//! `queries/use{Add,Edit,Delete,BulkDelete,Test}Connection*.ts*`.

mod form;
mod query;

use airflow_ui_api::TableState;
use airflow_ui_api::dto::admin::ConnectionCollection;
use airflow_ui_kit::forms::ConnectionTypes;
use airflow_ui_kit::{
    ActionBar, ActionBarCloseTrigger, ActionBarSelectionTrigger, ActionBarSeparator, ApiError,
    DataTable, DataTableColumn, DataTableRow, ErrorAlert, SearchBar, TableDisplay,
    Tooltip, format_number,
};
use dioxus::document::Title;
use dioxus::prelude::*;

use form::{
    AddConnectionButton, DeleteConnectionButton, DeleteConnectionsButton,
    DuplicateConnectionButton, EditConnectionButton, MetaErrorToast, TestConnectionButton,
};
use query::{ConnectionsUrlState, current_query, page_url, push_url, replace_url};

use crate::Route;
use crate::data::QueryKey as CacheKey;
use crate::data::config::use_config;
use crate::data::error::QueryError;
use crate::data::hooks::{QueryOptions, use_query};
use crate::data::operations::CONNECTION_HOOK_META;
use crate::data::server_fns;
use crate::shell::{table_labels, use_shell};

pub(crate) const OWNED_PREFIXES: &[&str] = &["/connections"];
pub(crate) const OWNED_ROUTES: &[&str] = &[];

pub(crate) fn page(route: &Route) -> Option<Element> {
    match route {
        Route::Connections {} => Some(rsx! { ConnectionsPage {} }),
        _ => None,
    }
}

const CONNECTIONS_CSS: &str = include_str!("connections.css");

/// The page.
#[component]
pub(crate) fn ConnectionsPage() -> Element {
    let shell = use_shell();
    let config = use_config()?;
    let fallback_page_size = config
        .data
        .as_ref()
        .map(|config| config.fallback_page_limit.max(1) as usize)
        .unwrap_or(50);
    let instance_name = config
        .data
        .as_ref()
        .map(|config| config.instance_name.clone())
        .unwrap_or_else(|| "Airflow".to_string());
    let version = config
        .data
        .as_ref()
        .map(|config| config.version.clone())
        .unwrap_or_default();
    let test_connection = config
        .data
        .as_ref()
        .map(|config| config.test_connection.clone())
        .unwrap_or_else(|| "Disabled".to_string());
    let title = format!(
        "{} - {instance_name}",
        shell.t("common", "admin.Connections")
    );
    let multi_team = config.data.as_ref().is_some_and(|config| config.multi_team);

    let initial_url = use_hook(current_query);
    let initial_state = ConnectionsUrlState::read(&initial_url, fallback_page_size);
    let mut state = use_signal(|| initial_state.clone());
    let mut url = use_signal(|| initial_url.clone());

    let (key, query_string) = state().api_query();
    let connections_query = use_query(
        key,
        move || {
            let query = query_string.clone();
            async move {
                server_fns::connections(Some(query))
                    .await
                    .map_err(QueryError::from_server_fn)
            }
        },
        // The reference page has no `placeholderData`: changing a filter clears the rows and the
        // DataTable shows its skeletons until the next page arrives.
        QueryOptions::default(),
    )?;

    // The provider hook metadata is a separate query; the reference prefetches it on page load
    // (`useConnectionTypeMeta()` in `Connections.tsx:157`).
    let types_query = use_query(
        CacheKey::new(CONNECTION_HOOK_META),
        || async {
            server_fns::connection_hook_meta()
                .await
                .map_err(QueryError::from_server_fn)
        },
        QueryOptions::default(),
    )?;
    let types = ConnectionTypes::from_hook_meta(types_query.data.clone().unwrap_or_default());
    let meta_error = types_query.error.clone();

    // Every state change writes the URL first, then re-renders the query key.
    let apply = use_callback(move |(next, push): (ConnectionsUrlState, bool)| {
        let existing = url.peek().clone();
        let next_url = page_url(&next, fallback_page_size, &existing);
        url.set(next_url.clone());
        state.set(next.clone());
        if push {
            push_url(&next_url);
        } else {
            replace_url(&next_url);
        }
    });

    let mut search_generation = use_signal(|| 0u64);
    let search = use_callback(move |value: String| {
        let next_generation = *search_generation.peek() + 1;
        search_generation.set(next_generation);
        // `SearchBar` debounces 200 ms upstream; a cleared search applies immediately like
        // `clearSearch` (`SearchBar.tsx:78-84`).
        if value.is_empty() {
            let mut next = state();
            next.search.clear();
            next.page_index = 0;
            apply.call((next, true));
            return;
        }
        spawn(async move {
            debounce().await;
            if *search_generation.peek() != next_generation {
                return;
            }
            let mut next = state();
            next.search = value;
            next.page_index = 0;
            apply.call((next, true));
        });
    });
    let advanced_search = use_callback(move |enabled: bool| {
        let mut next = state();
        next.advanced = enabled;
        apply.call((next, true));
    });
    let change_table = use_callback(move |table: TableState| {
        let mut next = state();
        next.page_index = table.page_index;
        next.page_size = table.page_size;
        next.sorting = table.sorting;
        apply.call((next, false));
    });

    let mut selected = use_signal(Vec::<String>::new);
    let selected_now = selected();
    let data = connections_query
        .data
        .clone()
        .unwrap_or(ConnectionCollection {
            connections: Vec::new(),
            total_entries: 0,
        });
    let error = connections_query.error.clone().map(|error| ApiError {
        status: error.status.unwrap_or(0),
        message: error.message.clone(),
        detail: None,
    });
    let columns = columns(&shell, multi_team);
    let rows: Vec<DataTableRow> = data
        .connections
        .iter()
        .map(|connection| {
            let actions = rsx! {
                div { class: "connections-actions",
                    TestConnectionButton {
                        connection: connection.clone(),
                        test_connection: test_connection.clone(),
                    }
                    EditConnectionButton {
                        connection: connection.clone(),
                        types: types.clone(),
                        disabled: !selected_now.is_empty(),
                        multi_team,
                    }
                    DuplicateConnectionButton {
                        connection: connection.clone(),
                        types: types.clone(),
                        disabled: !selected_now.is_empty(),
                        multi_team,
                    }
                    DeleteConnectionButton {
                        connection_id: connection.connection_id.clone(),
                        disabled: !selected_now.is_empty(),
                    }
                }
            };
            let mut cells = vec![
                rsx! { "{connection.connection_id}" },
                rsx! { "{connection.conn_type}" },
                rsx! { "{connection.description.clone().unwrap_or_default()}" },
                rsx! { "{connection.host.clone().unwrap_or_default()}" },
                rsx! {
                    "{connection.port.map(|port| port.to_string()).unwrap_or_default()}"
                },
            ];
            if multi_team {
                cells.push(rsx! {
                    crate::pages::teams::TeamName { team_name: connection.team_name.clone() }
                });
            }
            cells.push(actions);
            DataTableRow::new(connection.connection_id.clone(), cells)
        })
        .collect();

    let current = state();
    // The reference passes the namespaced key as `modelName` (`Connections.tsx:218`), and
    // DataTable uses it as the column-visibility storage key.
    let model = "admin:connections.connection".to_string();
    let model_for_count = {
        Callback::new(move |count: usize| {
            shell.t_args(
                "admin",
                "connections.connection",
                &airflow_ui_i18n::TranslateArgs::new().count(count as f64),
            )
        })
    };
    let model_no_count = shell.t("admin", "connections.connection_other");
    let no_rows = rsx! { NothingFoundInfo { version: version.clone() } };
    let total = data.total_entries.max(0) as usize;
    let is_loading = connections_query.is_loading();
    let search_placeholder = shell.t("admin", "connections.searchPlaceholder");
    let selected_count = selected_now.len();
    let selected_label = shell.t("admin", "deleteActions.selected");
    let delete_tooltip = shell.t("admin", "deleteActions.tooltip");
    let meta_error_title = shell.t("admin", "connections.typeMeta.error");

    rsx! {
        Title { "{title}" }
        style { dangerous_inner_html: CONNECTIONS_CSS }
        // `display: contents` scopes the page recipes without adding a box between the shell's
        // main column and the DataTable.
        div { class: "connections-page", style: "display:contents",
            MetaErrorToast { error: meta_error, title: meta_error_title }
            DataTable {
                    columns,
                    rows,
                    error_message: error.map(|error| rsx! { ErrorAlert { error } }),
                    model_name: model,
                    model_name_for_count: Some(model_for_count),
                    model_name_no_count: Some(model_no_count),
                    display_mode: TableDisplay::Table,
                    state: current.table_state(),
                    on_state_change: move |table| change_table.call(table),
                    total: (!is_loading).then_some(total),
                    no_rows_message: no_rows,
                    labels: table_labels(&shell),
                    selectable: true,
                    selected_rows: selected_now.clone(),
                    on_selection_change: move |next| selected.set(next),
                    filter_actions: rsx! {
                        SearchBar {
                            default_value: current.search.clone(),
                            placeholder: search_placeholder,
                            // `SearchBar` appends `search.hotkey`; `getMetaKey()` is Ctrl off macOS.
                            hotkey: Some("Ctrl+K".to_string()),
                            clear_label: shell.t("dags", "search.clear"),
                            advanced_search: Some(current.advanced),
                            on_change: move |value| search.call(value),
                            on_advanced_search_change: move |enabled| advanced_search.call(enabled),
                        }
                    },
                    primary_actions: rsx! {
                        AddConnectionButton {
                            types: types.clone(),
                            multi_team,
                        }
                    },
                }
                ActionBar {
                    open: selected_count > 0,
                    ActionBarSelectionTrigger {
                        "{format_number(selected_count)} {selected_label}"
                    }
                    ActionBarSeparator {}
                    Tooltip {
                        content: rsx! { "{delete_tooltip}" },
                        DeleteConnectionsButton {
                            connection_ids: selected_now.clone(),
                            on_cleared: move |_| selected.set(Vec::new()),
                        }
                    }
                    ActionBarCloseTrigger {
                        on_close: move |_| selected.set(Vec::new()),
                    }
                }
        }
    }
}

/// The column definitions in `getColumns` order (`Connections.tsx:81-143`).
fn columns(shell: &crate::shell::ShellContext, multi_team: bool) -> Vec<DataTableColumn> {
    let mut columns = vec![
        DataTableColumn::text(
            "connection_id",
            shell.t("admin", "connections.columns.connectionId"),
        ),
        DataTableColumn::text(
            "conn_type",
            shell.t("admin", "connections.columns.connectionType"),
        ),
        DataTableColumn::text("description", shell.t("admin", "columns.description")),
        DataTableColumn::text("host", shell.t("admin", "connections.columns.host")),
        DataTableColumn::text("port", shell.t("admin", "connections.columns.port")),
    ];
    if multi_team {
        columns.push(DataTableColumn::text("team_name", shell.t("admin", "columns.team")));
    }
    columns.push(
        DataTableColumn::new("actions", rsx! {})
            .not_sortable()
            .not_hideable()
            .skeleton_width(10),
    );
    columns
}

/// The empty-state panel (`NothingFoundInfo.tsx`).
#[component]
pub(crate) fn NothingFoundInfo(version: String) -> Element {
    let shell = use_shell();
    let docs_link = format!(
        "https://airflow.apache.org/docs/apache-airflow/{version}/howto/connection.html#visibility-in-ui-and-cli"
    );
    let title = shell.t("admin", "connections.nothingFound.title");
    let description = shell.t("admin", "connections.nothingFound.description");
    let learn_more = shell.t("admin", "connections.nothingFound.learnMore");
    let link = shell.t("admin", "connections.nothingFound.documentationLink");
    rsx! {
        div { class: "connections-nothing-found",
            p { class: "connections-nothing-found-title", "{title}" }
            p { "{description}" }
            p {
                "{learn_more} "
                a { href: docs_link, rel: "noopener noreferrer", target: "_blank", "{link}" }
            }
        }
    }
}

#[cfg(all(feature = "web", target_arch = "wasm32"))]
async fn debounce() {
    gloo_timers::future::TimeoutFuture::new(200).await;
}

#[cfg(not(all(feature = "web", target_arch = "wasm32")))]
async fn debounce() {}

#[cfg(all(test, feature = "server"))]
mod server_tests {
    use crate::server::{is_server_fn, test_ssr::get};
    use dioxus::server::axum::http::{Method, StatusCode};

    #[tokio::test]
    async fn ssr_renders_the_connections_page_with_its_data_shell() {
        let (status, content_type, body) = get("/connections").await;
        assert_eq!(status, StatusCode::OK);
        assert!(content_type.starts_with("text/html"));
        assert!(body.contains("Connections"), "{body}");
        assert!(
            body.contains(r#"data-testid="data-table-header""#),
            "{body}"
        );
        assert!(body.contains(r#"class="connections-page""#), "{body}");
        assert!(body.contains(r#"data-testid="table-list""#), "{body}");
        assert!(body.contains(r#"data-testid="search-dags""#), "{body}");
        assert!(body.contains("initial_dioxus_hydration_data"), "{body}");
        assert!(
            body.contains("<title>Connections - Airflow</title>")
                || body.contains("Connections - Airflow")
        );
        // Without a token both server functions answer 401; the page still renders its shell.
        assert!(body.contains("401"), "{body}");
    }

    #[test]
    fn the_connection_endpoints_are_registered() {
        for method in [Method::GET, Method::POST, Method::PATCH, Method::DELETE] {
            assert!(is_server_fn(&method, "/ui/api/connections"), "{method}");
        }
        assert!(is_server_fn(&Method::GET, "/ui/api/connections/hook_meta"));
        assert!(is_server_fn(&Method::POST, "/ui/api/connections/test"));
        assert!(is_server_fn(
            &Method::POST,
            "/ui/api/connections/bulk_delete"
        ));
    }
}
