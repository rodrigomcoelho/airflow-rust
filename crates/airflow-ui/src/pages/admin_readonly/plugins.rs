//! `/plugins`: the installed plugin list plus the plugin import error badge.
//!
//! Ports `pages/Plugins.tsx`: two non-sortable columns (name, source), URL-backed pagination from
//! `useTableURLState`, and `PluginImportErrors` rendered with `iconOnly` above the table
//! (`pages/Dashboard/Stats/PluginImportErrors.tsx`). The list is Python-defined, so it comes from
//! the same metadata child as `/api/v2/plugins`.

use airflow_ui_api::TableState;
use airflow_ui_api::dto::admin::PluginImportErrorCollection;
use airflow_ui_kit::{
    ApiError, DataTable, DataTableColumn, DataTableRow, Palette, StateBadge,
    format_number,
};
use dioxus::document::Title;
use dioxus::prelude::*;

use crate::data::QueryKey;
use crate::data::config::use_config;
use crate::data::error::QueryError;
use crate::data::hooks::{QueryOptions, use_query};
use crate::shell::{table_labels, use_shell};

use super::query::{ListUrlState, current_query, replace_url};
use super::server;

const PLUGIN_OPERATION: &str = "PluginServiceGetPlugins";
const IMPORT_ERROR_OPERATION: &str = "PluginServiceImportErrors";
const PAGE_NAME: &str = "/plugins";

/// `true` only in the wasm build. The React component fetches import errors after mount and
/// renders a skeleton first; SSR renders nothing and hydration matches.
const CLIENT: bool = cfg!(all(feature = "web", target_arch = "wasm32"));

/// The page.
#[component]
pub(crate) fn PluginsPage() -> Element {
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
    let title = format!("{} - {instance_name}", shell.t("common", "admin.Plugins"));

    let initial_url = use_hook(current_query);
    let initial_state = ListUrlState::read(&initial_url, page_size, PAGE_NAME);
    let mut state = use_signal(|| initial_state.clone());
    let mut url = use_signal(|| initial_url.clone());

    let pairs = state.read().api_pairs();
    let key = QueryKey::new(PLUGIN_OPERATION).params(pairs.clone());
    let query_string = super::query::api_query(&pairs);
    let plugins = use_query(
        key,
        move || {
            let query = query_string.clone();
            async move {
                server::plugin_list(Some(query))
                    .await
                    .map_err(QueryError::from_server_fn)
            }
        },
        QueryOptions::default(),
    )?;

    let import_errors_key = QueryKey::new(IMPORT_ERROR_OPERATION);
    let import_errors = use_query(
        import_errors_key,
        || async {
            server::plugin_import_errors()
                .await
                .map_err(QueryError::from_server_fn)
        },
        QueryOptions::<PluginImportErrorCollection> {
            enabled: CLIENT,
            ..QueryOptions::default()
        },
    )?;

    let change_page = use_callback(move |table: TableState| {
        let mut next = state();
        next.table = table;
        state.set(next.clone());
        let mut next_url = url.peek().clone();
        next.write(&mut next_url, page_size, PAGE_NAME);
        url.set(next_url.clone());
        replace_url(PAGE_NAME, &next_url);
    });

    let data = plugins.data.clone().unwrap_or_default();
    let rows: Vec<DataTableRow> = data
        .plugins
        .iter()
        .map(|plugin| {
            DataTableRow::new(
                plugin.name.clone(),
                vec![rsx! { "{plugin.name}" }, rsx! { "{plugin.source}" }],
            )
        })
        .collect();
    let total = plugins
        .data
        .as_ref()
        .map(|data| data.total_entries.max(0) as usize);
    let error = plugins.error.clone().map(list_error);
    let import_error = import_errors
        .error
        .clone()
        .filter(|error| error.status != Some(403))
        .map(list_error);
    let import_count = import_errors
        .data
        .as_ref()
        .map(|data| data.total_entries.max(0) as usize)
        .unwrap_or(0);
    let import_errors_data = import_errors
        .data
        .clone()
        .map(|data| data.import_errors)
        .unwrap_or_default();
    let model = shell.t_args(
        "admin",
        "plugins.plugin",
        &airflow_ui_i18n::TranslateArgs::new().count(0.0),
    );
    let model_for_count = {
        Callback::new(move |count: usize| {
            shell.t_args(
                "admin",
                "plugins.plugin",
                &airflow_ui_i18n::TranslateArgs::new().count(count as f64),
            )
        })
    };
    let import_error_label = shell.t_args(
        "admin",
        "plugins.importError",
        &airflow_ui_i18n::TranslateArgs::new().count(import_count as f64),
    );

    rsx! {
        Title { "{title}" }
        style { dangerous_inner_html: super::ADMIN_CSS }
        // `<Box px={2}>` around the import error badge and the DataTable.
        div { style: "padding-inline: var(--chakra-spacing-2)",
            PluginImportErrors {
                count: import_count,
                errors: import_errors_data,
                error: import_error,
                label: import_error_label,
            }
            DataTable {
                columns: vec![
                    DataTableColumn::text("name", shell.t("admin", "columns.name")).not_sortable(),
                    DataTableColumn::text("source", shell.t("admin", "plugins.columns.source"))
                        .not_sortable(),
                ],
                rows,
                model_name: model,
                model_name_for_count: Some(model_for_count),
                state: Some(state.read().table.clone()),
                on_state_change: move |table| change_page.call(table),
                total,
                error_message: error.map(|error| rsx! { airflow_ui_kit::ErrorAlert { error } }),
                labels: table_labels(&shell),
            }
        }
    }
}

/// `PluginImportErrors iconOnly`: nothing without errors, a failed badge with the count
/// otherwise. Clicking opens the error list.
#[component]
fn PluginImportErrors(
    count: usize,
    errors: Vec<airflow_ui_api::dto::admin::PluginImportError>,
    #[props(default)] error: Option<ApiError>,
    label: String,
) -> Element {
    let mut open = use_signal(|| false);
    let visible = count > 0;
    let error_node = error.map(|error| rsx! { airflow_ui_kit::ErrorAlert { error } });
    if !visible {
        return rsx! { {error_node} };
    }
    rsx! {
        div { class: "airflow-admin-import-errors",
            {error_node}
            button {
                r#type: "button",
                class: "airflow-admin-import-errors-trigger",
                title: label.clone(),
                onclick: move |_| open.set(true),
                StateBadge {
                    state: None,
                    palette: Some(Palette::Failed),
                    "{format_number(count)}"
                }
            }
            airflow_ui_kit::Dialog {
                open: open(),
                on_open_change: move |value| open.set(value),
                title: label.clone(),
                for import_error in errors {
                    div { class: "airflow-admin-import-error",
                        div { class: "airflow-admin-import-error-source", "{import_error.source}" }
                        pre { class: "airflow-admin-import-error-text", "{import_error.error}" }
                    }
                }
            }
        }
    }
}

fn list_error(error: QueryError) -> ApiError {
    ApiError {
        status: error.status.unwrap_or(0),
        message: error.message,
        detail: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use airflow_ui_api::QueryKey as UrlKey;

    #[test]
    fn the_state_writes_the_react_keys() {
        let mut state = ListUrlState::read(&airflow_ui_api::QueryParams::new(), 50, PAGE_NAME);
        state.table.page_index = 2;
        let mut url = airflow_ui_api::QueryParams::new();
        state.write(&mut url, 50, PAGE_NAME);
        assert_eq!(url.get(UrlKey::Offset), Some("2"));
        assert!(!url.contains(UrlKey::Limit));
    }

    #[test]
    fn a_403_import_error_keeps_its_status_for_the_caller_to_hide() {
        assert_eq!(
            list_error(QueryError::from_status(403, "Forbidden")).status,
            403
        );
    }
}
