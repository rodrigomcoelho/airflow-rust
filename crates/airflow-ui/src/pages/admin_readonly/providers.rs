//! `/providers`: the installed provider packages.
//!
//! Ports `pages/Providers.tsx`: three non-sortable columns (package, version, description),
//! URL-backed pagination, the package link to `documentation_url` (falling back to the Airflow
//! docs URL) and description tokens rendered as links when they are URLs. The list is
//! Python-defined, so it comes from the same metadata child as `/api/v2/providers`.

use airflow_ui_api::TableState;
use airflow_ui_kit::{ApiError, DataTable, DataTableColumn, DataTableRow, TableLabels};
use dioxus::document::Title;
use dioxus::prelude::*;

use crate::data::QueryKey;
use crate::data::config::use_config;
use crate::data::error::QueryError;
use crate::data::hooks::{QueryOptions, use_query};
use crate::shell::use_shell;

use super::query::{ListUrlState, current_query, replace_url};
use super::server;

const PROVIDER_OPERATION: &str = "ProviderServiceGetProviders";
const PAGE_NAME: &str = "/providers";

/// The page.
#[component]
pub(crate) fn ProvidersPage() -> Element {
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
    let title = format!("{} - {instance_name}", shell.t("common", "admin.Providers"));

    let initial_url = use_hook(current_query);
    let initial_state = ListUrlState::read(&initial_url, page_size, PAGE_NAME);
    let mut state = use_signal(|| initial_state.clone());
    let mut url = use_signal(|| initial_url.clone());

    let pairs = state.read().api_pairs();
    let key = QueryKey::new(PROVIDER_OPERATION).params(pairs.clone());
    let query_string = super::query::api_query(&pairs);
    let providers = use_query(
        key,
        move || {
            let query = query_string.clone();
            async move {
                server::provider_list(Some(query))
                    .await
                    .map_err(QueryError::from_server_fn)
            }
        },
        QueryOptions::default(),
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

    let data = providers
        .data
        .clone()
        .unwrap_or(airflow_ui_api::dto::admin::ProviderCollection {
            providers: Vec::new(),
            total_entries: 0,
        });
    let rows: Vec<DataTableRow> = data
        .providers
        .iter()
        .map(|provider| {
            DataTableRow::new(
                provider.package_name.clone(),
                vec![
                    package_cell(
                        &provider.package_name,
                        &provider.version,
                        provider.documentation_url.as_deref(),
                    ),
                    rsx! { "{provider.version}" },
                    description_cell(&provider.description),
                ],
            )
        })
        .collect();
    let total = providers
        .data
        .as_ref()
        .map(|data| data.total_entries.max(0) as usize);
    let error = providers.error.clone().map(|error| ApiError {
        status: error.status.unwrap_or(0),
        message: error.message,
        detail: None,
    });
    let model = shell.t_args(
        "admin",
        "providers.provider",
        &airflow_ui_i18n::TranslateArgs::new().count(0.0),
    );
    let model_for_count = {
        Callback::new(move |count: usize| {
            shell.t_args(
                "admin",
                "providers.provider",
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
                    DataTableColumn::text(
                        "package_name",
                        shell.t("admin", "providers.columns.packageName"),
                    )
                    .not_sortable(),
                    DataTableColumn::text("version", shell.t("admin", "providers.columns.version"))
                        .not_sortable(),
                    DataTableColumn::text(
                        "description",
                        shell.t("admin", "columns.description"),
                    )
                    .not_sortable(),
                ],
                rows,
                model_name: model,
                model_name_for_count: Some(model_for_count),
                state: Some(state.read().table.clone()),
                on_state_change: move |table| change_page.call(table),
                total,
                error_message: error.map(|error| rsx! { airflow_ui_kit::ErrorAlert { error } }),
                labels: TableLabels::default(),
            }
        }
    }
}

/// `documentation_url ?? https://airflow.apache.org/docs/<package>/<version>/`.
fn docs_url(package_name: &str, version: &str, documentation_url: Option<&str>) -> String {
    documentation_url
        .map(str::to_string)
        .unwrap_or_else(|| format!("https://airflow.apache.org/docs/{package_name}/{version}/"))
}

fn package_cell(package_name: &str, version: &str, documentation_url: Option<&str>) -> Element {
    let href = docs_url(package_name, version, documentation_url);
    rsx! {
        a {
            aria_label: "{package_name}",
            href: "{href}",
            rel: "noopener noreferrer",
            target: "_blank",
            style: "color: var(--chakra-colors-fg-info); text-decoration: underline; text-underline-offset: 2px",
            "{package_name}"
        }
    }
}

/// `description.replaceAll(/\n(?:and)?/gu, " ").split(" ")` with URL tokens linked.
fn description_cell(description: &str) -> Element {
    let parts = description_parts(description);
    rsx! {
        for (index, part) in parts.iter().enumerate() {
            if is_url(part) {
                a {
                    key: "{index}",
                    href: "{part}",
                    rel: "noopener noreferrer",
                    target: "_blank",
                    style: "color: var(--chakra-colors-fg-info); text-decoration: underline; text-underline-offset: 2px",
                    "{part}"
                }
            } else {
                span { key: "{index}", "{part} " }
            }
        }
    }
}

/// The React page removes the newline (and an `and` glued to it) and keeps the empty split
/// tokens, so each token renders followed by one space.
fn description_parts(description: &str) -> Vec<String> {
    let mut cleaned = String::with_capacity(description.len());
    let mut rest = description;
    while let Some(index) = rest.find('\n') {
        cleaned.push_str(&rest[..index]);
        cleaned.push(' ');
        rest = &rest[index + 1..];
        if let Some(after_and) = rest.strip_prefix("and") {
            rest = after_and;
        }
    }
    cleaned.push_str(rest);
    cleaned.split(' ').map(str::to_string).collect()
}

/// The subset of the upstream `urlRegex` that a token must match to become a link.
fn is_url(token: &str) -> bool {
    let Some(rest) = token
        .strip_prefix("http://")
        .or_else(|| token.strip_prefix("https://"))
    else {
        return false;
    };
    rest.starts_with(|character: char| character.is_ascii_alphanumeric())
        && token.chars().all(|character| {
            character.is_ascii_alphanumeric() || "-._~:/?#[]@!$&'()*+,;=%".contains(character)
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_docs_url_falls_back_to_the_airflow_page() {
        assert_eq!(
            docs_url("apache-airflow-providers-http", "5.0.0", None),
            "https://airflow.apache.org/docs/apache-airflow-providers-http/5.0.0/"
        );
        assert_eq!(
            docs_url("p", "1", Some("https://example.com/p")),
            "https://example.com/p"
        );
    }

    #[test]
    fn newlines_and_glued_ands_become_spaces() {
        // The replacement leaves the space that followed `and`, so splitting keeps an empty token,
        // exactly like `replaceAll(/\n(?:and)?/gu, " ").split(" ")`.
        assert_eq!(
            description_parts("Apache Airflow\nand providers\nfor you"),
            ["Apache", "Airflow", "", "providers", "for", "you"]
        );
    }

    #[test]
    fn only_full_url_tokens_become_links() {
        assert!(is_url("https://airflow.apache.org/docs/x/1/"));
        assert!(!is_url("https://"));
        assert!(!is_url("see https://airflow.apache.org"));
        assert!(!is_url("http://bad host"));
    }
}
