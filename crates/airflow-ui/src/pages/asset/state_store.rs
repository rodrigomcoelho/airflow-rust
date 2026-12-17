//! The asset state store tab (`pages/Asset/AssetStateStore/AssetStateStore.tsx`).
//!
//! The reference table: key, value, updated at, the writer of the last write and the row actions.
//! The store is scoped to the asset and shared across every Dag run, so its writer is either a
//! task instance (linked, with the Dag below it) or the API / a watcher.

use airflow_ui_kit::{
    ApiError, DataTable, DataTableColumn, DataTableRow, ErrorAlert, Time,
};
use airflow_ui_i18n::TranslateArgs;
use dioxus::prelude::*;
use serde_json::Value;

use crate::data::config::use_config;
use crate::data::error::QueryError;
use crate::data::hooks::{QueryOptions, use_query};
use crate::data::server_fns::asset as asset_api;
use crate::data::server_fns::asset::{
    AssetStateStoreCollection, AssetStateStoreEntry, AssetStateStoreWriter,
};
use crate::shell::{table_labels, use_shell};

use super::query::{StateStoreUrlState, current_query, replace_url};
use super::state_store_modal::{
    AddAssetStateStoreButton, ClearAllAssetStateStoreButton, DeleteAssetStateStoreButton,
    EditAssetStateStoreButton,
};

/// The state store tab; `path` is the tab's URL, used to read and write the query string.
#[component]
pub(crate) fn AssetStateStoreTab(asset_id: String, path: String) -> Element {
    let shell = use_shell();
    let config = use_config()?;
    let fallback_page_size = config
        .data
        .as_ref()
        .map(|config| config.fallback_page_limit.max(1) as usize)
        .unwrap_or(50);

    let initial_url = use_hook(current_query);
    let initial = StateStoreUrlState::read(&initial_url, fallback_page_size, &path);
    let mut state = use_signal(|| initial.clone());
    let mut url = use_signal(|| initial_url.clone());

    let (key, query_string) = state().api_query(&asset_id);
    let store_query = use_query(
        key,
        move || {
            let query = query_string.clone();
            async move {
                asset_api::asset_state_store(query)
                    .await
                    .map_err(QueryError::from_server_fn)
            }
        },
        QueryOptions::default(),
    )?;

    let change_table = {
        let path = path.clone();
        move |table: airflow_ui_api::TableState| {
            let mut next = state();
            next.page_index = table.page_index;
            next.page_size = table.page_size;
            let existing = url.peek().clone();
            let mut next_url = existing;
            next.write(&mut next_url, fallback_page_size, &path);
            url.set(next_url.clone());
            state.set(next);
            replace_url(&path, &next_url);
        }
    };

    let data = store_query.data.clone().unwrap_or(AssetStateStoreCollection {
        asset_state_store: Vec::new(),
        total_entries: 0,
    });
    let error = store_query.error.clone().map(|error| ApiError {
        status: error.status.unwrap_or(0),
        message: error.message.clone(),
        detail: None,
    });
    let timezone = shell.timezone();
    let columns = columns(&shell);
    let rows: Vec<DataTableRow> = data
        .asset_state_store
        .iter()
        .map(|entry| row(entry, &asset_id, &timezone))
        .collect();
    let total = data.total_entries.max(0) as usize;
    let is_loading = store_query.is_loading();
    let model = "assets:assetStateStore.entry".to_string();
    let model_for_count = {
        Callback::new(move |count: usize| {
            shell.t_args(
                "assets",
                "assetStateStore.entry",
                &TranslateArgs::new().count(count as f64),
            )
        })
    };
    let model_no_count = shell.t("assets", "assetStateStore.entry_other");
    let has_entries = total > 0;
    let reload = move |_| {};
    rsx! {
        div { class: "asset-store-tab",
            if let Some(error) = error {
                ErrorAlert { error: Some(error) }
            }
            DataTable {
                columns,
                rows,
                model_name: model,
                model_name_for_count: Some(model_for_count),
                model_name_no_count: Some(model_no_count),
                state: state().table_state(),
                on_state_change: change_table,
                total: Some(total),
                is_loading,
                skeleton_count: 5,
                hide_row_count_heading: true,
                show_columns_menu: Some(false),
                no_rows_message: Some(rsx! { "{shell.t(\"assets\", \"assetStateStore.emptyState\")}" }),
                primary_actions: rsx! {
                    if has_entries {
                        ClearAllAssetStateStoreButton { asset_id: asset_id.clone(), on_cleared: reload }
                    }
                    AddAssetStateStoreButton { asset_id: asset_id.clone(), on_saved: reload }
                },
                labels: table_labels(&shell),
            }
        }
    }
}

fn columns(shell: &crate::shell::ShellContext) -> Vec<DataTableColumn> {
    vec![
        DataTableColumn::text("key", shell.t("common", "key")),
        DataTableColumn::text("value", shell.t("common", "value")).not_sortable(),
        DataTableColumn::text("updated_at", shell.t("common", "table.updatedAt")),
        DataTableColumn::text("last_updated_by", shell.t("assets", "assetStateStore.lastUpdatedBy"))
            .not_sortable(),
        DataTableColumn::text("actions", "")
            .not_sortable()
            .not_hideable(),
    ]
}

fn row(entry: &AssetStateStoreEntry, asset_id: &str, timezone: &str) -> DataTableRow {
    let key = entry.key.clone();
    let value = entry.value.clone();
    let updated_at = entry.updated_at.clone();
    let writer = entry.last_updated_by.clone();
    let asset_id = asset_id.to_string();
    let timezone = timezone.to_string();
    let reload = move |_| {};
    DataTableRow::new(key.clone(), vec![
        rsx! { span { class: "asset-store-key", "{key}" } },
        rsx! { StoreValueCell { value: value.clone() } },
        rsx! { Time { datetime: Some(updated_at), timezone: timezone.clone() } },
        rsx! { LastUpdatedBy { writer: writer.clone() } },
        rsx! {
            div { class: "asset-store-actions",
                EditAssetStateStoreButton {
                    asset_id: asset_id.clone(),
                    store_key: key.clone(),
                    value: value.clone(),
                    on_saved: reload,
                }
                DeleteAssetStateStoreButton {
                    asset_id: asset_id.clone(),
                    store_key: key.clone(),
                    on_deleted: reload,
                }
            }
        },
    ])
}

/// `components/StoreValueCell.tsx`: objects (or strings that parse to objects) render as JSON,
/// every other value as text.
#[component]
fn StoreValueCell(value: Value) -> Element {
    match resolve_store_value(&value) {
        ResolvedValue::Json(json) => rsx! {
            pre { class: "asset-store-json", {serde_json::to_string_pretty(&json).unwrap_or_default()} }
        },
        ResolvedValue::Text(text) => rsx! { span { "{text}" } },
    }
}

enum ResolvedValue {
    Json(Value),
    Text(String),
}

fn resolve_store_value(value: &Value) -> ResolvedValue {
    if value.is_object() || value.is_array() {
        return ResolvedValue::Json(value.clone());
    }
    if let Value::String(raw) = value
        && let Ok(parsed) = serde_json::from_str::<Value>(raw)
        && (parsed.is_object() || parsed.is_array())
    {
        return ResolvedValue::Json(parsed);
    }
    ResolvedValue::Text(match value {
        Value::String(text) => text.clone(),
        other => other.to_string(),
    })
}

/// The writer cell: a task link with its Dag, or the API / watcher marker.
#[component]
fn LastUpdatedBy(#[props(default)] writer: Option<AssetStateStoreWriter>) -> Element {
    let shell = use_shell();
    let Some(writer) = writer else {
        return rsx! { p { class: "asset-store-muted", "—" } };
    };
    if let (Some(dag_id), Some(run_id), Some(task_id)) = (
        writer.dag_id.clone(),
        writer.run_id.clone(),
        writer.task_id.clone(),
    ) {
        let mut search = Vec::new();
        if let (Some(region_id), Some(region_index), Some(try_number)) =
            (writer.region_id.clone(), writer.region_index, writer.try_number)
        {
            search.push(("region_id", region_id));
            search.push(("region_index", region_index.to_string()));
            search.push(("try_number", try_number.to_string()));
        }
        let path = writer.map_index.filter(|index| *index > -1).map_or(
            format!("/dags/{dag_id}/runs/{run_id}/tasks/{task_id}"),
            |index| format!("/dags/{dag_id}/runs/{run_id}/tasks/{task_id}/mapped/{index}"),
        );
        let href = if search.is_empty() {
            path
        } else {
            let query = form_urlencoded::Serializer::new(String::new())
                .extend_pairs(search)
                .finish();
            format!("{path}?{query}")
        };
        return rsx! {
            div { class: "asset-store-writer",
                a { class: "asset-store-writer__task", href: airflow_ui_api::with_base(&href), "{task_id}" }
                span { class: "asset-store-writer__dag", "{dag_id}" }
            }
        };
    }
    let label = if writer.kind == "api" {
        shell.t("assets", "assetStateStore.lastUpdatedByApi")
    } else {
        shell.t("assets", "assetStateStore.lastUpdatedByWatcher")
    };
    rsx! { span { "{label}" } }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn store_values_resolve_like_the_reference() {
        assert!(matches!(
            resolve_store_value(&json!({"a": 1})),
            ResolvedValue::Json(_)
        ));
        assert!(matches!(
            resolve_store_value(&json!("{\"a\":1}")),
            ResolvedValue::Json(_)
        ));
        assert!(matches!(
            resolve_store_value(&json!("plain")),
            ResolvedValue::Text(text) if text == "plain"
        ));
        assert!(matches!(
            resolve_store_value(&json!(42)),
            ResolvedValue::Text(text) if text == "42"
        ));
    }
}
