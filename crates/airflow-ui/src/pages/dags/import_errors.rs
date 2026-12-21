//! `pages/Dashboard/Stats/DagImportErrors.tsx` and `DagImportErrorsModal.tsx` (Airflow 3.4.1).
//!
//! The Dags list heading shows a failed-count badge scoped to the selected bundle; a failed
//! import-error query never surfaces as an error banner. Clicking opens the paginated error list
//! with file search, reparse, bundle labels when multiple bundles exist and stack-trace copy.

use airflow_ui_api::dto::bundles::DagBundleCollection;
use airflow_ui_api::dto::dashboard::ImportErrorCollection;
use airflow_ui_kit::{Dialog, DialogSize, Palette, SearchBar, StateBadge, format_number};
use dioxus::prelude::*;

use crate::data::QueryKey as CacheKey;
use crate::data::config::use_auto_refresh;
use crate::data::dashboard::import_errors as fetch_import_errors;
use crate::data::error::QueryError;
use crate::data::hooks::{QueryOptions, use_query};
use crate::data::operations::BUNDLE_LIST;
use crate::data::refresh::RefetchInterval;
use crate::pages::bundles::detail::DagImportErrorDetails;
use crate::shell::use_shell;

const IMPORT_ERRORS: &str = "ImportErrorServiceGetImportErrors";
const PAGE_LIMIT: usize = 15;
const CLIENT: bool = cfg!(all(feature = "web", target_arch = "wasm32"));

const IMPORT_ERRORS_CSS: &str = r#"
.dag-import-errors-trigger {
  display: inline-flex;
  align-items: center;
  padding: 0;
  border: 0;
  background: transparent;
  color: inherit;
  cursor: pointer;
  line-height: inherit;
}
.dag-import-errors-modal__search {
  margin-bottom: var(--chakra-spacing-3);
}
.dag-import-errors-modal__search .airflow-search-bar {
  width: 100%;
  max-width: none;
}
.dag-import-errors__list {
  display: flex;
  flex-direction: column;
  gap: var(--chakra-spacing-2);
}
.dag-import-errors__item {
  padding: var(--chakra-spacing-3);
  border: 1px solid var(--chakra-colors-border);
  border-radius: var(--chakra-radii-md);
}
.dag-import-errors__pagination {
  display: flex;
  align-items: center;
  justify-content: flex-end;
  gap: var(--chakra-spacing-2);
}
"#;

fn import_error_query(
    bundle_name: Option<&str>,
    search: &str,
    limit: usize,
    page: usize,
) -> String {
    let mut pairs: Vec<(String, String)> = Vec::new();
    if let Some(bundle) = bundle_name.filter(|value| !value.is_empty()) {
        pairs.push(("bundle_name".to_string(), bundle.to_string()));
    }
    if !search.is_empty() {
        pairs.push(("filename_pattern".to_string(), search.to_string()));
    }
    pairs.push(("limit".to_string(), limit.to_string()));
    pairs.push((
        "offset".to_string(),
        (limit.saturating_mul(page.saturating_sub(1))).to_string(),
    ));
    form_urlencoded::Serializer::new(String::new())
        .extend_pairs(pairs)
        .finish()
}

fn import_error_key(
    bundle_name: Option<&str>,
    search: &str,
    limit: usize,
    page: usize,
) -> CacheKey {
    let mut key = CacheKey::new(IMPORT_ERRORS);
    if let Some(bundle) = bundle_name.filter(|value| !value.is_empty()) {
        key = key.param("bundle_name", bundle);
    }
    if !search.is_empty() {
        key = key.param("filename_pattern", search);
    }
    key.param("limit", limit.to_string())
        .param("offset", limit.saturating_mul(page.saturating_sub(1)).to_string())
}

fn import_error_badge_count(data: Option<&ImportErrorCollection>) -> usize {
    data.map(|collection| collection.total_entries.max(0) as usize)
        .unwrap_or(0)
}

fn file_warning_icon(size: u32) -> Element {
    rsx! {
        svg {
            class: "airflow-icon",
            "aria-hidden": "true",
            "focusable": "false",
            width: "{size}",
            height: "{size}",
            view_box: "0 0 24 24",
            fill: "none",
            stroke: "currentColor",
            stroke_width: "2",
            stroke_linecap: "round",
            stroke_linejoin: "round",
            path { d: "M15 2H6a2 2 0 0 0-2 2v16a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V7Z" }
            path { d: "M14 2v4a2 2 0 0 0 2 2h4" }
            path { d: "M12 9v4" }
            path { d: "M12 17h.01" }
        }
    }
}

/// The `DagImportErrors` badge (`iconOnly` on the Dags list header).
#[component]
pub(crate) fn DagImportErrors(#[props(default)] bundle_name: Option<String>) -> Element {
    let shell = use_shell();
    let mut open = use_signal(|| false);
    let bundle = bundle_name.clone().filter(|value| !value.is_empty());
    let query = import_error_query(bundle.as_deref(), "", 1, 1);
    let key = import_error_key(bundle.as_deref(), "", 1, 1);
    let result = use_query(
        key,
        move || {
            let query = query.clone();
            async move {
                fetch_import_errors(Some(query))
                    .await
                    .map_err(QueryError::from_server_fn)
            }
        },
        QueryOptions {
            enabled: CLIENT,
            ..QueryOptions::default()
        },
    )?;
    let count = import_error_badge_count(result.data.as_ref());
    let label = shell.t_args(
        "dashboard",
        "importErrors.dagImportError",
        &airflow_ui_i18n::TranslateArgs::new().count(count as f64),
    );
    rsx! {
        if count > 0 {
            button {
                r#type: "button",
                class: "dag-import-errors-trigger",
                title: label.clone(),
                aria_label: label.clone(),
                "data-testid": "dag-import-errors-badge",
                onclick: move |_| open.set(true),
                StateBadge {
                    state: None,
                    palette: Some(Palette::Failed),
                    show_icon: false,
                    children: rsx! {
                        {file_warning_icon(16)}
                        span { "{format_number(count)}" }
                    },
                }
            }
        }
        DagImportErrorsModal {
            bundle_name: bundle_name,
            open: open(),
            on_close: move |_| open.set(false),
        }
    }
}

#[component]
fn DagImportErrorsModal(
    #[props(default)] bundle_name: Option<String>,
    open: bool,
    on_close: EventHandler<()>,
) -> Element {
    let shell = use_shell();
    let auto_refresh = use_auto_refresh()?;
    let mut page = use_signal(|| 1usize);
    let mut search = use_signal(String::new);
    let mut poll_after_reparse = use_signal(|| false);
    let bundle = bundle_name.filter(|value| !value.is_empty());

    use_effect(use_reactive((&open,), move |(open,)| {
        if !open {
            page.set(1);
            search.set(String::new());
            poll_after_reparse.set(false);
        }
    }));

    let current_page = page();
    let query_text = import_error_query(bundle.as_deref(), &search(), PAGE_LIMIT, current_page);
    let errors_key = import_error_key(bundle.as_deref(), &search(), PAGE_LIMIT, current_page);
    let errors_query = use_query(
        errors_key,
        move || {
            let query = query_text.clone();
            async move {
                fetch_import_errors(Some(query))
                    .await
                    .map_err(QueryError::from_server_fn)
            }
        },
        QueryOptions::<ImportErrorCollection> {
            enabled: open,
            refetch_interval: Some(RefetchInterval::dynamic(move |_data| {
                if poll_after_reparse() {
                    auto_refresh.base()
                } else {
                    None
                }
            })),
            ..QueryOptions::default()
        },
    )?;

    let bundles_key = CacheKey::new(BUNDLE_LIST)
        .param("limit", "1")
        .param("offset", "0");
    let bundles_query = use_query(
        bundles_key,
        || async {
            crate::data::server_fns::dag_bundles(Some("limit=1&offset=0".to_string()))
                .await
                .map_err(QueryError::from_server_fn)
        },
        QueryOptions::<DagBundleCollection> {
            enabled: open,
            ..QueryOptions::default()
        },
    )?;
    let has_multiple_bundles = bundles_query
        .data
        .as_ref()
        .is_some_and(|bundles| bundles.total_entries > 1);

    let data = errors_query.data.clone().unwrap_or(ImportErrorCollection {
        import_errors: Vec::new(),
        total_entries: 0,
    });
    let total = data.total_entries.max(0) as usize;
    let page_count = total.div_ceil(PAGE_LIMIT).max(1);
    let shown_page = current_page.min(page_count);
    let title = shell.t_args(
        "dashboard",
        "importErrors.dagImportError",
        &airflow_ui_i18n::TranslateArgs::new().count(total as f64),
    );
    let search_placeholder = shell.t("dashboard", "importErrors.searchByFile");
    let clear_label = shell.t("dags", "search.clear");
    let timezone = shell.timezone();
    let footer = (page_count > 1).then(|| {
        rsx! {
            div { class: "dag-import-errors__pagination",
                button {
                    r#type: "button",
                    class: "airflow-button airflow-button--outline airflow-button--sm",
                    aria_label: "Previous page",
                    disabled: shown_page <= 1,
                    onclick: move |_| page.set(shown_page.saturating_sub(1)),
                    "‹"
                }
                span { "{shown_page} / {page_count}" }
                button {
                    r#type: "button",
                    class: "airflow-button airflow-button--outline airflow-button--sm",
                    aria_label: "Next page",
                    disabled: shown_page >= page_count,
                    onclick: move |_| page.set(shown_page + 1),
                    "›"
                }
            }
        }
    });

    let mut close = move |_| {
        page.set(1);
        search.set(String::new());
        poll_after_reparse.set(false);
        on_close.call(());
    };
    let reset_search = move |value: String| {
        search.set(value);
        page.set(1);
    };
    let reset_for_open_change = move |next: bool| {
        if !next {
            close(());
        }
    };

    rsx! {
        Dialog {
            open,
            on_open_change: reset_for_open_change,
            title: title.clone(),
            size: DialogSize::Xl,
            "data-testid": "dag-import-errors-modal",
            footer,
            style { dangerous_inner_html: "{IMPORT_ERRORS_CSS}\n{crate::pages::bundles::BUNDLES_CSS}" }
            div { class: "dag-import-errors-modal__search",
                SearchBar {
                    placeholder: search_placeholder,
                    hotkey_disabled: true,
                    default_value: search(),
                    clear_label,
                    on_change: reset_search,
                }
            }
            div { class: "dag-import-errors__list",
                for import_error in data.import_errors.iter() {
                    div { key: "{import_error.id}", class: "dag-import-errors__item",
                        DagImportErrorDetails {
                            import_error: import_error.clone(),
                            timezone: timezone.clone(),
                            show_bundle: has_multiple_bundles,
                            on_reparsed: EventHandler::new(move |()| poll_after_reparse.set(true)),
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn query_scopes_the_bundle_only_when_selected() {
        assert_eq!(import_error_query(None, "", 1, 1), "limit=1&offset=0");
        assert_eq!(
            import_error_query(Some(""), "broken", 15, 2),
            "filename_pattern=broken&limit=15&offset=15"
        );
        assert_eq!(
            import_error_query(Some("bundle-a"), "foo bar", PAGE_LIMIT, 3),
            "bundle_name=bundle-a&filename_pattern=foo+bar&limit=15&offset=30"
        );
    }

    #[test]
    fn key_and_query_carry_the_same_scope() {
        let key = import_error_key(Some("bundle-a"), "broken", PAGE_LIMIT, 2);
        assert!(key.url().contains("ImportErrorServiceGetImportErrors?"));
        assert!(key.url().contains("bundle_name=bundle-a"));
        assert!(key.url().contains("filename_pattern=broken"));
        assert!(key.url().contains("limit=15"));
        assert!(key.url().contains("offset=15"));
    }

    #[test]
    fn a_failed_or_empty_import_error_query_hides_the_badge() {
        assert_eq!(import_error_badge_count(None), 0);
        assert_eq!(
            import_error_badge_count(Some(&ImportErrorCollection {
                import_errors: Vec::new(),
                total_entries: 0,
            })),
            0
        );
        assert_eq!(
            import_error_badge_count(Some(&ImportErrorCollection {
                import_errors: Vec::new(),
                total_entries: 3,
            })),
            3
        );
    }
}
