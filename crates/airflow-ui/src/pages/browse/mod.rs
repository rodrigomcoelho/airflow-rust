//! Browse pages (RT-29): `/deadlines` and `/events`.
//!
//! Ports `pages/Deadlines/index.tsx` and `pages/Events/{Events,EventsFilters}.tsx` of Apache
//! Airflow 3.4.0. Both are list pages with the shared `DataTable` and `FilterBar`; the audit log
//! renders the `extra` column as a JSON preview with a page-level expand/collapse control.
//!
//! Data comes from `/ui/api/deadlines` and `/ui/api/events` server functions backed by
//! `airflow-api-core` in process (ADR-118). The pages read and write the same URL keys as the
//! reference, so bookmarks, presets and shared links keep working.

mod deadlines;
// Detail shells mount the scoped table (`EventsTable`) from here.
pub(crate) mod events;
mod query;

#[cfg(all(feature = "web", target_arch = "wasm32"))]
use airflow_ui_api::LocalStorage;
use airflow_ui_api::{QueryKey, QueryParams};
use airflow_ui_kit::filters::{PresetSave, delete_preset, save_preset, toggle_default};
#[cfg(all(feature = "web", target_arch = "wasm32"))]
use airflow_ui_kit::filters::{
    load_default_preset, load_presets, store_default_preset, store_presets,
};
use airflow_ui_kit::{
    FilterBar, FilterBarLabels, FilterConfig, FilterValues, PresetFilter, PresetFiltersMenu,
    PresetLabels,
};
use dioxus::prelude::*;

use crate::Route;
use crate::shell::{ShellContext, use_shell};

pub(crate) use deadlines::DeadlinesPage;
pub(crate) use events::EventsPage;
pub(crate) use query::{
    api_query, current_query, list_url_state, push_url, replace_url, write_table,
};

pub(crate) const BROWSE_CSS: &str = include_str!("browse.css");

/// The two browse lists this unit owns (RT-29).
pub(crate) const OWNED_PREFIXES: &[&str] = &["/deadlines", "/events"];
/// No exact route is owned: the browse pages are whole prefixes.
pub(crate) const OWNED_ROUTES: &[&str] = &[];

/// The route variants this unit renders; every other variant stays with the placeholder.
pub(crate) fn page(route: &Route) -> Option<Element> {
    match route {
        Route::Deadlines {} => Some(rsx! { DeadlinesPage {} }),
        Route::Events {} => Some(rsx! { EventsPage {} }),
        _ => None,
    }
}

/// `FilterBar` labels shared by both pages (RT-27 copied the same set).
pub(crate) fn filter_labels(shell: ShellContext) -> FilterBarLabels {
    FilterBarLabels {
        add_filter: shell.t("common", "filters.addFilter"),
        reset: shell.t("common", "reset"),
        remove_filter: shell.t("common", "filters.removeFilter"),
        match_any: shell.t("common", "table.tagMode.any"),
        match_all: shell.t("common", "table.tagMode.all"),
        select_date_range: shell.t("common", "filters.selectDateRange"),
        from: shell.t("common", "table.from"),
        to: shell.t("common", "table.to"),
        date: shell.t("common", "filters.date"),
        time: shell.t("common", "filters.time"),
        start_time: shell.t("common", "filters.startTime"),
        end_time: shell.t("common", "filters.endTime"),
        no_results: shell.t("common", "table.noResultsFound"),
        no_tags: shell.t("common", "table.noTagsFound"),
    }
}

/// The preset-filter menu labels (`presetFilters.*`), translated from the active locale.
fn preset_labels(shell: &ShellContext) -> PresetLabels {
    PresetLabels {
        title: shell.t("common", "presetFilters.title"),
        name_placeholder: shell.t("common", "presetFilters.namePlaceholder"),
        save: shell.t("common", "presetFilters.save"),
        empty: shell.t("common", "presetFilters.empty"),
        nothing_to_save: shell.t("common", "presetFilters.nothingToSave"),
        duplicate: shell.t("common", "presetFilters.duplicate"),
        save_info: shell.t("common", "presetFilters.info.save"),
        default_info: shell.t("common", "presetFilters.info.default"),
        storage_info: shell.t("common", "presetFilters.info.storage"),
        set_default: shell.t("common", "presetFilters.setDefault"),
        unset_default: shell.t("common", "presetFilters.unsetDefault"),
        delete_title: shell.t("common", "presetFilters.deleteTitle"),
        delete_warning: shell.t("common", "presetFilters.deleteWarning"),
        delete: shell.t("common", "delete"),
        cancel: shell.t("common", "modal.cancel"),
    }
}

/// A `FilterBar` with the localStorage-backed preset menu.
///
/// `PresetFiltersMenu` is part of the reference `FilterBar` (`FilterBar.tsx:255`), so both pages
/// render it. The menu owns its popover state; the page keeps the URL, which is what a preset is.
/// Applying a preset hands the preset's query to the page, which re-reads its table and filters
/// from it like `PresetFiltersMenu.applyPreset`.
#[component]
pub(crate) fn BrowseFilterBar(
    configs: Vec<FilterConfig>,
    initial_values: FilterValues,
    /// The page's current URL query, already normalized by its last write.
    current: QueryParams,
    /// The page path, used for the persisted preset keys.
    path: String,
    /// The explicit `advanced_search` choices per search bar (`useAdvancedSearch`).
    #[props(default)]
    advanced_search: Vec<(QueryKey, bool)>,
    #[props(default)] on_advanced_search_change: Option<EventHandler<(QueryKey, bool)>>,
    on_filters_change: EventHandler<FilterValues>,
    on_apply: EventHandler<QueryParams>,
) -> Element {
    let shell = use_shell();

    // SSR renders the empty set; the first client effect loads the browser's copy.
    let mut presets = use_signal(Vec::<PresetFilter>::new);
    let mut default_preset = use_signal(|| Option::<String>::None);
    let _preset_path = path.clone();
    use_effect(move || {
        #[cfg(all(feature = "web", target_arch = "wasm32"))]
        {
            let storage = browser_storage();
            presets.set(load_presets(&storage, &_preset_path));
            default_preset.set(load_default_preset(&storage, &_preset_path));
        }
    });

    let _save_path = path.clone();
    let save_current = current.clone();
    let save_filter_preset = use_callback(move |preset: PresetFilter| {
        let mut next = presets();
        if save_preset(&mut next, &preset.name, &save_current) == PresetSave::Saved {
            presets.set(next.clone());
            #[cfg(all(feature = "web", target_arch = "wasm32"))]
            store_presets(&mut browser_storage(), &_save_path, &next);
        }
    });
    let _delete_path = path.clone();
    let delete_filter_preset = use_callback(move |name: String| {
        let mut next = presets();
        let next_default = delete_preset(&mut next, default_preset.peek().as_deref(), &name);
        presets.set(next.clone());
        default_preset.set(next_default.clone());
        #[cfg(all(feature = "web", target_arch = "wasm32"))]
        {
            let mut storage = browser_storage();
            store_presets(&mut storage, &_delete_path, &next);
            store_default_preset(&mut storage, &_delete_path, next_default.as_deref());
        }
    });
    let _toggle_path = path.clone();
    let toggle_filter_preset_default = use_callback(move |name: String| {
        let next = toggle_default(default_preset.peek().as_deref(), &name);
        default_preset.set(next.clone());
        #[cfg(all(feature = "web", target_arch = "wasm32"))]
        store_default_preset(&mut browser_storage(), &_toggle_path, next.as_deref());
    });

    rsx! {
        FilterBar {
            configs: configs.clone(),
            initial_values,
            advanced_search,
            on_advanced_search_change,
            on_filters_change: move |values| on_filters_change.call(values),
            timezone: shell.timezone(),
            labels: filter_labels(shell),
            preset_filters: rsx! {
                PresetFiltersMenu {
                    presets: presets(),
                    default_preset: default_preset(),
                    current: current.clone(),
                    labels: preset_labels(&shell),
                    on_save: move |preset| save_filter_preset.call(preset),
                    on_apply: move |preset: PresetFilter| on_apply.call(preset.params()),
                    on_delete: move |name| delete_filter_preset.call(name),
                    on_toggle_default: move |name| toggle_filter_preset_default.call(name),
                }
            },
        }
    }
}

/// 100 ms, the `useFiltersHandler` debounce.
#[cfg(all(feature = "web", target_arch = "wasm32"))]
pub(crate) async fn debounce() {
    gloo_timers::future::TimeoutFuture::new(100).await;
}

#[cfg(not(all(feature = "web", target_arch = "wasm32")))]
pub(crate) async fn debounce() {}

#[cfg(all(feature = "web", target_arch = "wasm32"))]
fn browser_storage() -> impl LocalStorage {
    struct BrowserStorage;

    impl LocalStorage for BrowserStorage {
        fn get(&self, key: &str) -> Option<String> {
            web_sys::window()?
                .local_storage()
                .ok()
                .flatten()?
                .get_item(key)
                .ok()
                .flatten()
        }

        fn set(&mut self, key: &str, value: &str) {
            if let Some(storage) =
                web_sys::window().and_then(|window| window.local_storage().ok().flatten())
            {
                let _ = storage.set_item(key, value);
            }
        }

        fn remove(&mut self, key: &str) {
            if let Some(storage) =
                web_sys::window().and_then(|window| window.local_storage().ok().flatten())
            {
                let _ = storage.remove_item(key);
            }
        }
    }

    BrowserStorage
}

#[cfg(test)]
mod tests {
    /// Detail shells import the scoped table from this module.
    #[test]
    fn the_scoped_events_table_is_exported() {
        let _ = super::events::EventsTable;
    }
}

#[cfg(all(test, feature = "server"))]
mod server_tests {
    use crate::server::{is_server_fn, test_ssr::get};
    use dioxus::server::axum::http::{Method, StatusCode};

    #[tokio::test]
    async fn ssr_renders_the_browse_pages_with_their_tables() {
        for (path, title, heading) in [
            ("/deadlines", "Deadlines", "Deadlines"),
            ("/events", "Audit Log", "Events"),
        ] {
            let (status, content_type, body) = get(path).await;
            assert_eq!(status, StatusCode::OK, "{path}");
            assert!(
                content_type.starts_with("text/html"),
                "{path}: {content_type}"
            );
            assert!(
                body.contains(&format!("<title>{title} - Airflow</title>")),
                "{path} title: {body}"
            );
            assert!(
                body.contains(r#"data-testid="data-table-header""#),
                "{path} table header: {body}"
            );
            assert!(
                body.contains(&format!(">{heading}<")),
                "{path} heading {heading}: {body}"
            );
            // Both pages render the reference FilterBar with its preset menu.
            assert!(body.contains("Add Filter"), "{path}: {body}");
            // Without a token the data server function answers 401; the page still renders.
            assert!(body.contains("401"), "{path}: {body}");
        }
    }

    #[test]
    fn the_browse_endpoints_are_registered() {
        for path in ["/ui/api/events", "/ui/api/deadlines"] {
            assert!(is_server_fn(&Method::GET, path), "{path} is not registered");
        }
        assert!(!is_server_fn(&Method::POST, "/ui/api/events"));
        assert!(!is_server_fn(&Method::POST, "/ui/api/deadlines"));
    }
}
