//! `/variables`: the Variables admin page (RT-25).
//!
//! Ports `pages/Variables/Variables.tsx` of Apache Airflow 3.4.0: a sortable table with selection,
//! a debounced key search with the match-anywhere toggle, add/edit/delete dialogs, bulk delete and
//! a JSON file import. Airflow 3.4.0 has no export action on this page. Masked (encrypted) values
//! arrive already redacted from `airflow-api-core`; the table renders them as the API returns them.
//!
//! Data comes from `/ui/api/variables` server functions, which call `airflow-api-core` in process
//! (ADR-118) with the same `limit`/`offset`/`order_by`/key-pattern parameters as `/api/v2/variables`.

mod cells;
mod delete;
mod form;
mod icons;
mod import;
mod query;

use airflow_ui_api::TableState;
use airflow_ui_api::dto::admin::{VariableCollection, VariableResponse};
use airflow_ui_kit::{
    ActionBar, ActionBarCloseTrigger, ActionBarSelectionTrigger, ActionBarSeparator, ApiError,
    Button, ButtonSize, ButtonVariant, DataTable, DataTableColumn, DataTableRow, SearchBar,
    TableDisplay, format_number,
};
use dioxus::document::Title;
use dioxus::prelude::*;

use cells::{EncryptedCell, VariableKeyCell, VariableTextCell};
use delete::{BulkDeleteVariablesButton, DeleteVariableButton};
use form::{AddVariableButton, EditVariableButton};
use import::ImportVariablesButton;
use query::{VariablesUrlState, current_query, page_url, push_url, replace_url};

use crate::Route;
use crate::data::config::use_config;
use crate::data::error::QueryError;
use crate::data::hooks::{QueryOptions, use_query};
use crate::data::server_fns;
use crate::shell::{table_labels, use_shell};

pub(crate) const OWNED_PREFIXES: &[&str] = &["/variables"];
pub(crate) const OWNED_ROUTES: &[&str] = &[];

pub(crate) fn page(route: &Route) -> Option<Element> {
    match route {
        Route::Variables {} => Some(rsx! { VariablesPage {} }),
        _ => None,
    }
}

const VARIABLES_CSS: &str = include_str!("variables.css");

/// The page.
#[component]
pub(crate) fn VariablesPage() -> Element {
    let shell = use_shell();
    let config = use_config()?;
    let instance_name = config
        .data
        .as_ref()
        .map(|config| config.instance_name.clone())
        .unwrap_or_else(|| "Airflow".to_string());
    let title = format!("{} - {instance_name}", shell.t("common", "admin.Variables"));
    let multi_team = config.data.as_ref().is_some_and(|config| config.multi_team);

    let initial_url = use_hook(current_query);
    let initial_state = VariablesUrlState::read(&initial_url);
    let mut state = use_signal(|| initial_state.clone());
    let mut url = use_signal(|| initial_url.clone());
    let mut selected = use_signal(Vec::<String>::new);
    let mut expanded = use_signal(|| false);

    let (key, query_string) = state().api_query();
    let variables_query = use_query(
        key,
        move || {
            let query = query_string.clone();
            async move {
                server_fns::variables(Some(query))
                    .await
                    .map_err(QueryError::from_server_fn)
            }
        },
        // The reference page has no `placeholderData`: changing a filter clears the rows and the
        // table shows its skeletons until the next page arrives.
        QueryOptions::default(),
    )?;

    // Every state change writes the URL first, then re-renders the query key.
    let apply = use_callback(move |(next, push): (VariablesUrlState, bool)| {
        let existing = url.peek().clone();
        let next_url = page_url(&next, &existing);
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
    let change_state = use_callback(move |table: TableState| {
        let mut next = state();
        next.page_index = table.page_index;
        next.page_size = table.page_size;
        next.sorting = table.sorting;
        apply.call((next, false));
    });

    let data = variables_query.data.clone().unwrap_or(VariableCollection {
        variables: Vec::new(),
        total_entries: 0,
    });
    let error = variables_query.error.clone().map(|error| ApiError {
        status: error.status.unwrap_or(0),
        message: error.message.clone(),
        detail: None,
    });
    let rows_present = !data.variables.is_empty();
    let current = state();
    let selected_now = selected();
    let has_selection = !selected_now.is_empty();
    let is_expanded = expanded();
    let is_loading = variables_query.is_loading();

    let search_placeholder = shell.t("admin", "variables.searchPlaceholder");
    let no_rows = shell.t("admin", "variables.noRowsMessage");
    let clear_label = shell.t("dags", "search.clear");
    let expand_label = shell.t("common", "expand.expand");
    let collapse_label = shell.t("common", "expand.collapse");
    let delete_selected = shell.t("admin", "deleteActions.selected");
    let close_label = shell.t("common", "modal.cancel");
    rsx! {
        Title { "{title}" }
        style { dangerous_inner_html: VARIABLES_CSS }
        // `display: contents` scopes the page recipes without adding a box between the shell's
        // main column and the DataTable.
        div { class: "variables-page", style: "display:contents",
            if let Some(error) = error {
                airflow_ui_kit::ErrorAlert { error }
            }
            DataTable {
                columns: variable_columns(&shell, multi_team),
                rows: data
                    .variables
                    .iter()
                    .map(|variable| variable_row(variable.clone(), is_expanded, has_selection, multi_team))
                    .collect(),
                model_name: shell.t_args(
                    "admin",
                    "variables.variable",
                    &airflow_ui_i18n::TranslateArgs::new().count(0.0),
                ),
                model_name_for_count: Some(Callback::new(move |count: usize| {
                    shell.t_args(
                        "admin",
                        "variables.variable",
                        &airflow_ui_i18n::TranslateArgs::new().count(count as f64),
                    )
                })),
                display_mode: TableDisplay::Table,
                state: current.table_state(),
                on_state_change: move |table| change_state.call(table),
                total: (!is_loading).then_some(data.total_entries.max(0) as usize),
                no_rows_message: rsx! { "{no_rows}" },
                labels: table_labels(&shell),
                selectable: true,
                selected_rows: selected_now.clone(),
                on_selection_change: move |keys| selected.set(keys),
                filter_actions: rsx! {
                    SearchBar {
                        default_value: current.search.clone(),
                        placeholder: search_placeholder,
                        hotkey: Some("Ctrl+K".to_string()),
                        clear_label,
                        advanced_search: Some(current.advanced),
                        on_change: move |value| search.call(value),
                        on_advanced_search_change: move |enabled| advanced_search.call(enabled),
                    }
                },
                presentation_actions: (rows_present).then(|| rsx! {
                    div { class: "variables-expand-buttons",
                        Button {
                            size: ButtonSize::Sm,
                            variant: if is_expanded { ButtonVariant::Solid } else { ButtonVariant::Outline },
                            class: "airflow-icon-button",
                            "data-testid": "expand-all-button",
                            "aria-label": expand_label.clone(),
                            title: expand_label,
                            onclick: move |_| expanded.set(true),
                            {icons::md_expand(14)}
                        }
                        Button {
                            size: ButtonSize::Sm,
                            variant: if is_expanded { ButtonVariant::Outline } else { ButtonVariant::Solid },
                            class: "airflow-icon-button",
                            "data-testid": "collapse-all-button",
                            "aria-label": collapse_label.clone(),
                            title: collapse_label,
                            onclick: move |_| expanded.set(false),
                            {icons::md_compress(14)}
                        }
                    }
                }),
                primary_actions: rsx! {
                    ImportVariablesButton { disabled: has_selection }
                    AddVariableButton { disabled: has_selection, multi_team }
                },
            }
            ActionBar { open: has_selection,
                ActionBarSelectionTrigger {
                    "{format_number(selected_now.len())} {delete_selected}"
                }
                ActionBarSeparator {}
                BulkDeleteVariablesButton {
                    keys: selected_now.clone(),
                    clear_selections: move |_| selected.set(Vec::new()),
                }
                ActionBarCloseTrigger {
                    on_close: move |_| selected.set(Vec::new()),
                    label: close_label,
                }
            }
        }
    }
}

/// The visible columns in `getColumns` order (`Variables.tsx:57-143`); the leading selection
/// checkbox is DataTable's `selectable` column.
fn variable_columns(shell: &crate::shell::ShellContext, multi_team: bool) -> Vec<DataTableColumn> {
    let mut columns = vec![
        DataTableColumn::text("key", shell.t("admin", "columns.key")),
        DataTableColumn::text("value", shell.t("admin", "columns.value")),
        DataTableColumn::text("description", shell.t("admin", "columns.description")),
        DataTableColumn::text(
            "is_encrypted",
            shell.t("admin", "variables.columns.isEncrypted"),
        ),
    ];
    if multi_team {
        columns.push(DataTableColumn::text("team_name", shell.t("admin", "columns.team")));
    }
    columns.push(
        DataTableColumn::text("actions", "")
            .not_sortable()
            .not_hideable()
            .skeleton_width(10),
    );
    columns
}

/// One row in `getColumns` cell order.
fn variable_row(
    variable: VariableResponse,
    expanded: bool,
    has_selection: bool,
    multi_team: bool,
) -> DataTableRow {
    let key = variable.key.clone();
    let mut cells = vec![
        rsx! { VariableKeyCell { variable: variable.clone() } },
        rsx! { VariableTextCell { text: variable.value.clone(), expanded } },
        rsx! { VariableTextCell { text: variable.description.clone(), expanded } },
        rsx! { EncryptedCell { value: variable.is_encrypted } },
    ];
    if multi_team {
        cells.push(rsx! {
            crate::pages::teams::TeamName { team_name: variable.team_name.clone() }
        });
    }
    cells.push(rsx! {
        div { class: "variables-actions",
            EditVariableButton {
                variable: variable.clone(),
                disabled: has_selection,
                multi_team,
            }
            DeleteVariableButton { delete_key: variable.key.clone(), disabled: has_selection }
        }
    });
    DataTableRow::new(key, cells)
}

#[cfg(all(feature = "web", target_arch = "wasm32"))]
async fn debounce() {
    gloo_timers::future::TimeoutFuture::new(200).await;
}

#[cfg(not(all(feature = "web", target_arch = "wasm32")))]
async fn debounce() {}

#[cfg(test)]
mod tests {
    use airflow_ui_api::dto::admin::VariableCollection;
    use airflow_ui_api::{Sort, TableState};

    use super::*;
    use crate::shell::context::provide_shell_with;
    use crate::shell::model::ShellData;
    use crate::shell::preferences::Bootstrap;

    fn fixture() -> VariableCollection {
        VariableCollection {
            variables: vec![
                VariableResponse {
                    key: "ui_parity_greeting".into(),
                    value: Some("hello from the parity fixture".into()),
                    description: Some("Fixture variable".into()),
                    is_encrypted: false,
                    team_name: None,
                },
                VariableResponse {
                    key: "ui_parity_thresholds".into(),
                    value: Some(r#"{"warning": 10, "critical": 20}"#.into()),
                    description: Some("Fixture JSON variable".into()),
                    is_encrypted: false,
                    team_name: None,
                },
            ],
            total_entries: 2,
        }
    }

    #[component]
    fn Fixture(children: Element) -> Element {
        let _ = provide_shell_with(
            Bootstrap {
                language: "en".to_string(),
                timezone: "UTC".to_string(),
                ..Default::default()
            },
            ShellData::default(),
        );
        rsx! { {children} }
    }

    #[component]
    fn TableFixture(collection: VariableCollection) -> Element {
        let shell = use_shell();
        rsx! {
            DataTable {
                columns: variable_columns(&shell, false),
                rows: collection
                    .variables
                    .iter()
                    .map(|variable| variable_row(variable.clone(), false, false, false))
                    .collect(),
                model_name: "Variables".to_string(),
                state: TableState {
                    page_index: 0,
                    page_size: 30,
                    cursor: None,
                    sorting: vec![Sort {
                        id: "key".to_string(),
                        desc: false
                    }],
                },
                total: Some(2),
                selectable: true,
            }
        }
    }

    #[test]
    fn ssr_renders_the_variables_table_and_rows() {
        let html = dioxus_ssr::render_element(rsx! {
            Fixture {
                TableFixture { collection: fixture() }
            }
        });
        assert!(html.contains("ui_parity_greeting"), "{html}");
        assert!(html.contains("Is Encrypted"), "{html}");
        assert!(html.contains(r#"data-testid="table-cell-key""#), "{html}");
        assert!(
            html.contains(r#"data-testid="table-cell-select""#),
            "{html}"
        );
        assert!(
            html.contains(r#"data-testid="table-cell-actions""#),
            "{html}"
        );
    }
}

#[cfg(all(test, feature = "server"))]
mod server_tests {
    use crate::server::{is_server_fn, test_ssr::get};
    use dioxus::server::axum::http::{Method, StatusCode};

    #[tokio::test]
    async fn ssr_renders_the_variables_page_with_its_data_shell() {
        let (status, content_type, body) = get("/variables").await;
        assert_eq!(status, StatusCode::OK);
        assert!(content_type.starts_with("text/html"));
        assert!(body.contains("Variables"), "{body}");
        assert!(
            body.contains(r#"data-testid="data-table-header""#),
            "{body}"
        );
        assert!(body.contains(r#"class="variables-page""#), "{body}");
        assert!(body.contains(r#"class="airflow-data-table""#), "{body}");
        assert!(body.contains("initial_dioxus_hydration_data"), "{body}");
        // The page title composes the instance name like `useDocumentTitleProvider`.
        assert!(
            body.contains("<title>Variables - Airflow</title>")
                || body.contains("Variables - Airflow")
        );
        // Without a token the list server function answers 401; the page still renders its shell.
        assert!(body.contains("401"), "{body}");
    }

    #[test]
    fn the_variable_endpoints_are_registered() {
        assert!(is_server_fn(&Method::GET, "/ui/api/variables"));
        assert!(is_server_fn(&Method::POST, "/ui/api/variables"));
        assert!(is_server_fn(&Method::PATCH, "/ui/api/variables"));
        assert!(is_server_fn(&Method::PATCH, "/ui/api/variables/bulk"));
    }
}
