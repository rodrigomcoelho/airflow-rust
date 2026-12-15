//! `/configs`: the read-only configuration table.
//!
//! Ports `pages/Configs/Configs.tsx`: three non-sortable columns (section, key, value), no URL
//! state and no pagination (the React page hands DataTable no `initialState`), and the
//! `[api] expose_config` 403 rendered by `ErrorAlert`.

use airflow_ui_api::dto::admin::Config;
use airflow_ui_kit::{ApiError, DataTable, DataTableColumn, DataTableRow};
use dioxus::document::Title;
use dioxus::prelude::*;

use crate::data::error::QueryError;
use crate::data::hooks::{QueryOptions, use_query};
use crate::shell::{table_labels, use_shell};

use super::server;

/// The generated `/api/v2/config` operation name (`useConfigServiceGetConfigKey`). The BFF's
/// `/ui/config` uses the plural operation, so the cache entries stay separate.
const CONFIG_OPERATION: &str = "ConfigServiceGetConfig";

/// The page.
#[component]
pub(crate) fn ConfigsPage() -> Element {
    let shell = use_shell();
    let config = crate::data::config::use_config()?;
    let instance_name = config
        .data
        .as_ref()
        .map(|config| config.instance_name.clone())
        .unwrap_or_else(|| "Airflow".to_string());
    let title = format!("{} - {instance_name}", shell.t("common", "admin.Config"));

    let query = use_query(
        crate::data::QueryKey::new(CONFIG_OPERATION),
        || async {
            server::config_sections()
                .await
                .map_err(QueryError::from_server_fn)
        },
        QueryOptions::<Config>::default(),
    )?;

    let data = query.data.clone().unwrap_or(Config {
        sections: Vec::new(),
    });
    let render: Vec<(String, String, String)> = data
        .sections
        .iter()
        .flat_map(|section| {
            section.options.iter().map(|option| {
                (
                    section.name.clone(),
                    option.key.clone(),
                    option.value.clone(),
                )
            })
        })
        .collect();
    let rows: Vec<DataTableRow> = render
        .iter()
        .map(|(section, key, value)| {
            DataTableRow::new(
                format!("{section}:{key}"),
                vec![rsx! { "{section}" }, rsx! { "{key}" }, rsx! { "{value}" }],
            )
        })
        .collect();
    let total = render.len();
    let error = query.error.clone().map(config_error);
    let model = shell.t_args(
        "admin",
        "config.config",
        &airflow_ui_i18n::TranslateArgs::new().count(0.0),
    );
    let model_for_count = {
        Callback::new(move |count: usize| {
            shell.t_args(
                "admin",
                "config.config",
                &airflow_ui_i18n::TranslateArgs::new().count(count as f64),
            )
        })
    };

    rsx! {
        Title { "{title}" }
        style { dangerous_inner_html: super::ADMIN_CSS }
        // `<Box px={2}>` around the DataTable.
        div { style: "padding-inline: var(--chakra-spacing-2)",
            DataTable {
                columns: vec![
                    DataTableColumn::text("section", shell.t("admin", "config.columns.section"))
                        .not_sortable(),
                    DataTableColumn::text("key", shell.t("admin", "columns.key")).not_sortable(),
                    DataTableColumn::text("value", shell.t("admin", "columns.value")).not_sortable(),
                ],
                rows,
                model_name: model,
                model_name_for_count: Some(model_for_count),
                total: Some(total),
                error_message: error.map(|error| rsx! { airflow_ui_kit::ErrorAlert { error } }),
                labels: table_labels(&shell),
            }
        }
    }
}

/// The reference's `ErrorAlert`: a 403 shows the status text and the API detail; other failures
/// show the server-function message.
fn config_error(error: QueryError) -> ApiError {
    match error.status {
        Some(403) => ApiError {
            status: 403,
            message: "Forbidden".to_string(),
            detail: Some(error.message),
        },
        status => ApiError {
            status: status.unwrap_or(0),
            message: error.message,
            detail: None,
        },
    }
}

/// Keeps the shared `CONFIG` operation name visible in the module documentation and proves the
/// two config queries cannot share a cache entry.
#[cfg(test)]
mod tests {
    use super::*;
    use crate::data::operations::CONFIG as UI_CONFIG_OPERATION;

    #[test]
    fn the_page_operation_differs_from_the_ui_config_operation() {
        assert_eq!(CONFIG_OPERATION, "ConfigServiceGetConfig");
        assert_ne!(CONFIG_OPERATION, UI_CONFIG_OPERATION);
    }

    #[test]
    fn a_403_keeps_the_reference_two_line_error() {
        let error = config_error(QueryError::from_status(
            403,
            "Your Airflow administrator chose not to expose the configuration, most likely for security reasons.",
        ));
        assert_eq!(error.status, 403);
        assert_eq!(error.message, "Forbidden");
        assert!(
            error
                .detail
                .as_deref()
                .unwrap_or_default()
                .contains("expose")
        );
    }
}
