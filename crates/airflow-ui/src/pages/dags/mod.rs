//! `/dags`: the Dag list (RT-02), ported from `pages/DagsList/*` of Apache Airflow 3.4.0.
//!
//! The page keeps the reference structure: the Dags sub-nav, the folder panel, a DataTable with
//! card and table display, the search + FilterBar header, the card-view sort select, and the
//! per-row pause/trigger/favorite/delete actions. Data comes from `/ui/api/dags*` server
//! functions (ADR-118), which run the native BFF in process.

pub(crate) mod actions;
mod card;
mod columns;
mod filters;
pub(crate) mod fns;
pub(crate) mod import_errors;
mod query;

use std::collections::BTreeMap;

use airflow_ui_api::dto::dags::{
    DagFolder, DagRecentTaskStateCounts, DagRunStateCounts, UiDagCollection,
};
use airflow_ui_api::{MemoryStorage, QueryKey, QueryParams, TableState, UserSettings};
use airflow_ui_i18n::TranslateArgs;
use airflow_ui_kit::{
    ApiError, DataTable, DataTableRow, ErrorAlert, FilterBar, FilterValues, MatchMode, SearchBar,
    TableDisplay,
};
use dioxus::document::Title;
use dioxus::prelude::*;

use crate::Route;
use crate::data::config::use_config;
use crate::data::error::QueryError;
use crate::data::hooks::{QueryOptions, use_query};
use crate::shell::{DagsLayout, filter_bar_labels, table_labels, use_shell};

pub(crate) const OWNED_PREFIXES: &[&str] = &[];
pub(crate) const OWNED_ROUTES: &[&str] = &["/dags"];

pub(crate) fn page(route: &Route) -> Option<Element> {
    match route {
        Route::Dags {} => Some(rsx! { DagsPage {} }),
        _ => None,
    }
}

use actions::PAUSE_CSS;
use query::{
    ADVANCED_SEARCH_KEY, current_query, page_url, push_url, read_table_state, replace_url,
    sort_from_value, sort_options, sort_value,
};

const DAGS_CSS: &str = include_str!("dags.css");

/// The page.
#[component]
pub(crate) fn DagsPage() -> Element {
    let shell = use_shell();
    let config = use_config()?;
    let instance_name = config
        .data
        .as_ref()
        .map(|config| config.instance_name.clone())
        .unwrap_or_else(|| "Airflow".to_string());
    let title = format!("{} - {instance_name}", shell.t("common", "nav.dags"));
    let fallback_page_size = config
        .data
        .as_ref()
        .map(|config| config.fallback_page_limit.max(1) as usize)
        .unwrap_or(50);
    let confirm_pause = config
        .data
        .as_ref()
        .is_some_and(|config| config.require_confirmation_dag_change);
    let multi_team = config.data.as_ref().is_some_and(|config| config.multi_team);
    let team_options = crate::pages::teams::use_team_options(multi_team)?;

    let settings = use_hook(default_settings);
    let mut show_table = use_signal(|| settings.dags_list_is_table());
    let mut show_folders = use_signal(|| settings.dags_list_show_folders);
    let show_recent_tasks = use_signal(|| settings.dags_list_show_recent_tasks);

    // `useLocalStorage` reads after mount, so the SSR tree is the default and the browser's saved
    // display/folder preferences are applied on the first client effect.
    #[cfg(all(feature = "web", target_arch = "wasm32"))]
    use_effect(move || {
        let settings = load_browser_settings();
        let mut show_table = show_table;
        let mut show_folders = show_folders;
        let mut show_recent_tasks = show_recent_tasks;
        show_table.set(settings.dags_list_is_table());
        show_folders.set(settings.dags_list_show_folders);
        show_recent_tasks.set(settings.dags_list_show_recent_tasks);
    });
    let initial_url = use_hook(current_query);
    let hide_paused = config
        .data
        .as_ref()
        .is_some_and(|config| config.hide_paused_dags_by_default);
    // `usePausedDefault`: derive the default during render so the first query already
    // carries `paused=false`, then seed the URL once on the client with the same key.
    let seed_paused = hide_paused
        && !initial_url.contains(QueryKey::Paused)
        && !initial_url.contains(QueryKey::SchedulingState);
    let mut url = use_signal(|| query::effective_params(&initial_url, hide_paused));
    let mut paused_seeded = use_signal(|| false);
    #[cfg(all(feature = "web", target_arch = "wasm32"))]
    use_effect(move || {
        if !seed_paused || *paused_seeded.peek() {
            return;
        }
        paused_seeded.set(true);
        replace_url(&url.peek().clone());
    });
    #[cfg(not(all(feature = "web", target_arch = "wasm32")))]
    let _ = (&mut paused_seeded, seed_paused);

    // `DagsListSearchProvider`: the last Dags query (without paging/sorting position) feeds the
    // sidebar and sub-nav links back to this list. React keeps it in memory; full page loads
    // through the fallback need the per-tab sessionStorage mirror.
    let dags_search = crate::shell::dags_search::try_dags_list_search();
    #[cfg(all(feature = "web", target_arch = "wasm32"))]
    use_effect(move || {
        let stripped =
            airflow_ui_api::strip_dags_list_position(&url()).to_query_string();
        if let Some(context) = dags_search {
            context.set(stripped.clone());
        }
        crate::shell::dags_search::persist_dags_search(&stripped);
    });
    #[cfg(not(all(feature = "web", target_arch = "wasm32")))]
    let _ = dags_search;

    let current = url();
    // `advanced_search=tags` is persisted in the URL; the localStorage fallback
    // (`advanced_search-tags`) stays URL-only like every other filter bar here.
    let tags_advanced = query::tags_advanced_search(&current);
    let mut tag_pattern = use_signal(String::new);
    let mut tag_search_requested = use_signal(|| false);
    let mut tag_generation = use_signal(|| 0u64);
    let tag_search = use_callback(move |pattern: String| {
        let generation = *tag_generation.peek() + 1;
        tag_generation.set(generation);
        tag_search_requested.set(true);
        if pattern.is_empty() {
            tag_pattern.set(String::new());
            return;
        }
        spawn(async move {
            debounce().await;
            if *tag_generation.peek() != generation {
                return;
            }
            tag_pattern.set(pattern);
        });
    });
    let tag_options_query = query::tag_options_query(&tag_pattern(), tags_advanced);
    let tag_options_key = crate::data::QueryKey::new(query::DAG_TAGS).param("query", &tag_options_query);
    let tags_query = use_query(
        tag_options_key,
        move || {
            let query = tag_options_query.clone();
            async move {
                fns::dag_tags(Some(query))
                    .await
                    .map_err(QueryError::from_server_fn)
            }
        },
        QueryOptions {
            enabled: tag_search_requested(),
            ..QueryOptions::default()
        },
    )?;
    let table: TableState = read_table_state(&current, fallback_page_size);
    let (dag_key, dag_query_string) = query::api_query(&current, fallback_page_size, show_table());
    let team_pairs = crate::pages::teams::pairs_from_params(&current);
    let dag_key = dag_key.params(team_pairs.clone());
    let dag_query_string = crate::pages::teams::append_pairs(dag_query_string, &team_pairs);
    let dags_query = use_query(
        dag_key,
        move || {
            let query = dag_query_string.clone();
            async move {
                fns::dags(Some(query))
                    .await
                    .map_err(QueryError::from_server_fn)
            }
        },
        QueryOptions::placeholder(),
    )?;

    let folders_query = use_query(
        crate::data::QueryKey::new(crate::data::operations::DAG_FOLDERS),
        || async { fns::dag_folders().await.map_err(QueryError::from_server_fn) },
        QueryOptions::placeholder(),
    )?;

    let collection = dags_query.data.clone().unwrap_or(UiDagCollection {
        total_entries: 0,
        dags: Vec::new(),
    });
    let dags = collection.dags.clone();
    let dag_ids: Vec<String> = dags.iter().map(|dag| dag.dag_id.clone()).collect();

    let counts_key = query::run_state_counts_key(&dag_ids);
    let counts_query_string = query::run_state_counts_query(&dag_ids);
    let counts_query = use_query(
        counts_key,
        move || {
            let query = counts_query_string.clone();
            async move {
                fns::dag_run_state_counts(Some(query))
                    .await
                    .map_err(QueryError::from_server_fn)
            }
        },
        QueryOptions {
            enabled: !dag_ids.is_empty(),
            placeholder_data: true,
            ..QueryOptions::default()
        },
    )?;
    let counts_by_dag: BTreeMap<String, DagRunStateCounts> = counts_query
        .data
        .clone()
        .map(|collection| {
            collection
                .dags
                .into_iter()
                .map(|entry| (entry.dag_id, entry.state_counts))
                .collect()
        })
        .unwrap_or_default();
    let state_count_limit = counts_query
        .data
        .as_ref()
        .map(|collection| collection.state_count_limit);

    let run_ids: Vec<i64> = dags
        .iter()
        .filter_map(|dag| dag.latest_dag_runs.first().map(|run| run.id))
        .collect();
    let recent_key = query::recent_task_counts_key(&run_ids);
    let recent_query_string = query::recent_task_counts_query(&run_ids);
    let recent_query = use_query(
        recent_key,
        move || {
            let query = recent_query_string.clone();
            async move {
                fns::dag_recent_task_state_counts(Some(query))
                    .await
                    .map_err(QueryError::from_server_fn)
            }
        },
        QueryOptions {
            enabled: show_recent_tasks() && !run_ids.is_empty(),
            placeholder_data: true,
            ..QueryOptions::default()
        },
    )?;
    // Deleted runs can linger in the counts response after the Dag no longer exposes a
    // latest run; only Dags the list currently shows keep their recent-task strip.
    let dags_with_runs: std::collections::HashSet<&str> = dags
        .iter()
        .filter(|dag| !dag.latest_dag_runs.is_empty())
        .map(|dag| dag.dag_id.as_str())
        .collect();
    let recent_by_dag: BTreeMap<String, DagRecentTaskStateCounts> = recent_query
        .data
        .clone()
        .map(|collection| {
            collection
                .dags
                .into_iter()
                .filter(|entry| dags_with_runs.contains(entry.dag_id.as_str()))
                .map(|entry| (entry.dag_id.clone(), entry))
                .collect()
        })
        .unwrap_or_default();

    let folders = folders_query
        .data
        .clone()
        .map(|collection| collection.folders)
        .unwrap_or_default();
    let folders_loading = folders_query.is_loading();
    let selected_folder = current.get(QueryKey::DagFolder).map(str::to_string);
    let selected_bundle = current.get(QueryKey::DagBundle).map(str::to_string);
    let has_folder_selection = selected_folder.is_some() || selected_bundle.is_some();
    let has_folder_tree = folders_loading
        || has_folder_tree_nodes(&folders)
        || selected_folder.is_some()
        || selected_bundle.is_some();
    let show_folder_tree = has_folder_tree && show_folders();
    let mut configs = filters::filter_configs(&shell);
    if multi_team {
        configs.push(crate::pages::teams::filter_config(&shell, &team_options));
    }
    if let Some(collection) = tags_query.data.as_ref() {
        let options: Vec<airflow_ui_kit::FilterOption> = collection
            .tags
            .iter()
            .map(|tag| airflow_ui_kit::FilterOption::new(tag.clone(), tag.clone()))
            .collect();
        for config in &mut configs {
            if config.key == QueryKey::Tags {
                config.options = options.clone();
            }
        }
    }
    let initial_filters = airflow_ui_kit::filters::read_filter_values(&configs, &current);
    let match_modes = vec![(
        QueryKey::TagsMatchMode,
        airflow_ui_kit::filters::match_mode(&current, Some(QueryKey::TagsMatchMode)),
    )];

    let apply = use_callback(move |(next, push): (QueryParams, bool)| {
        url.set(next.clone());
        if push {
            push_url(&next);
        } else {
            replace_url(&next);
        }
    });
    let reset_configs = configs.clone();
    let reset_all = use_callback(move |()| {
        let next = query::reset_filters(&url(), &reset_configs);
        apply.call((next, true));
    });

    let mut search_generation = use_signal(|| 0u64);
    let search = use_callback(move |value: String| {
        let next_generation = *search_generation.peek() + 1;
        search_generation.set(next_generation);
        if value.is_empty() {
            let mut next = url();
            if next.get(QueryKey::NamePattern).is_none() {
                return;
            }
            next.remove(QueryKey::NamePattern);
            next.remove(QueryKey::Offset);
            apply.call((next, true));
            return;
        }
        spawn(async move {
            debounce().await;
            if *search_generation.peek() != next_generation {
                return;
            }
            let mut next = url();
            next.set(QueryKey::NamePattern, value);
            next.remove(QueryKey::Offset);
            apply.call((next, true));
        });
    });
    let advanced = filters::advanced_search_enabled(&current);
    let advanced_toggle = use_callback(move |enabled: bool| {
        let mut next = url();
        next.set_advanced_search(ADVANCED_SEARCH_KEY, enabled);
        apply.call((next, true));
    });
    let filter_advanced_toggle = use_callback(move |(key, enabled): (QueryKey, bool)| {
        let mut next = url();
        next.set_advanced_search(key.as_str(), enabled);
        apply.call((next, true));
    });
    let filters_for_change = configs.clone();
    let filter_change = use_callback(move |values: FilterValues| {
        let mut next = url();
        airflow_ui_kit::filters::apply_filter_values(&mut next, &filters_for_change, &values);
        next.remove(QueryKey::Offset);
        next.remove(QueryKey::Cursor);
        apply.call((next, true));
    });
    let match_mode_change = use_callback(move |(key, mode): (QueryKey, MatchMode)| {
        let mut next = url();
        airflow_ui_kit::filters::set_match_mode(&mut next, Some(key), mode);
        apply.call((next, false));
    });
    let sort_change = use_callback(move |value: String| {
        let next = url();
        let mut sorting = read_table_state(&next, fallback_page_size);
        sorting.sorting = vec![sort_from_value(&value)];
        sorting.page_index = 0;
        let next = page_url(&next, &sorting, fallback_page_size, show_table());
        apply.call((next, false));
    });
    let table_change = use_callback(move |state: TableState| {
        let next = page_url(&url(), &state, fallback_page_size, show_table());
        apply.call((next, false));
    });
    let folder_change = use_callback(move |(bundle, folder): (Option<String>, Option<String>)| {
        let mut next = url();
        match bundle.filter(|value| !value.is_empty()) {
            Some(bundle) => next.set(QueryKey::DagBundle, bundle),
            None => next.remove(QueryKey::DagBundle),
        }
        match folder.filter(|value| !value.is_empty()) {
            Some(folder) => next.set(QueryKey::DagFolder, folder),
            None => next.remove(QueryKey::DagFolder),
        }
        next.remove(QueryKey::Offset);
        apply.call((next, true));
    });
    let display_change = use_callback(move |next: TableDisplay| {
        let table = next == TableDisplay::Table;
        show_table.set(table);
        persist_display(table);
    });

    let error = dags_query.error.clone().map(|error| ApiError {
        status: error.status.unwrap_or(0),
        message: error.message.clone(),
        detail: None,
    });
    let is_loading = dags_query.is_loading();
    let total = collection.total_entries.max(0) as usize;

    let table_columns = columns::columns(multi_team, show_recent_tasks());
    let rows: Vec<DataTableRow> = dags
        .iter()
        .map(|dag| {
            let state_counts = counts_by_dag.get(&dag.dag_id).cloned();
            let recent = recent_by_dag.get(&dag.dag_id).cloned();
            let card = rsx! {
                card::DagCard {
                    dag: dag.clone(),
                    run_state_counts: state_counts.clone(),
                    run_state_counts_loading: counts_query.is_loading(),
                    state_count_limit,
                    recent_tasks: recent.clone(),
                    recent_tasks_loading: recent_query.is_loading(),
                    show_recent_tasks: show_recent_tasks(),
                    current: current.clone(),
                    confirm_pause,
                    multi_team,
                }
            };
            columns::row(
                dag.clone(),
                state_counts,
                counts_query.is_loading(),
                state_count_limit,
                recent,
                recent_query.is_loading(),
                show_recent_tasks(),
                multi_team,
                confirm_pause,
                current.clone(),
            )
            .with_card(card)
        })
        .collect();

    let model_for_count = Callback::new(move |count: usize| {
        shell.t_args("common", "dag", &TranslateArgs::new().count(count as f64))
    });
    let plural_model = shell.t("common", "dag_other");
    let no_rows = shell.t_args(
        "common",
        "noItemsFound",
        &TranslateArgs::new().var(
            "modelName",
            &shell.t_args("common", "dag", &TranslateArgs::new().count(0.0)),
        ),
    );
    let sort_current = sort_value(&table);
    let sort_label = sort_options()
        .into_iter()
        .find(|(value, _)| *value == sort_current)
        .map(|(_, key)| shell.t("dags", key))
        .unwrap_or_else(|| shell.t("dags", "sort.placeholder"));
    let mut sort_open = use_signal(|| false);
    let sort_items: Vec<(String, String)> = sort_options()
        .into_iter()
        .map(|(value, key)| (value.to_string(), shell.t("dags", key)))
        .collect();
    let filters_labels = filter_bar_labels(&shell);
    let table_labels = table_labels(&shell);

    rsx! {
        Title { "{title}" }
        style { dangerous_inner_html: "{DAGS_CSS}\n{PAUSE_CSS}" }
        DagsLayout {
            div { class: "dags-page", style: "display:contents",
                div { class: "dags-layout",
                        if show_folder_tree {
                            aside { class: "dags-folders",
                                FolderTree {
                                    folders,
                                    loading: folders_loading,
                                    selected_bundle: selected_bundle.clone(),
                                    selected_folder,
                                    on_select: move |selection| folder_change.call(selection),
                                }
                            }
                        }
                        div { class: "dags-main",
                            DataTable {
                                columns: table_columns,
                                rows,
                                model_name: "common:dag".to_string(),
                                model_name_for_count: Some(model_for_count),
                                model_name_no_count: Some(plural_model),
                                display_mode: if show_table() { TableDisplay::Table } else { TableDisplay::Card },
                                state: Some(table),
                                on_state_change: move |state| table_change.call(state),
                                total: Some(total),
                                is_loading,
                                skeleton_count: if show_table() { 10 } else { 5 },
                                card_skeleton: rsx! { div { class: "dags-card-skeleton" } },
                                error_message: error.clone().map(|error| rsx! { ErrorAlert { error: Some(error) } }),
                                no_rows_message: rsx! { "{no_rows}" },
                                enable_multi_sort: true,
                                show_display_toggle: true,
                                on_display_toggle_change: move |display| display_change.call(display),
                                heading_extra: Some(rsx! {
                                    import_errors::DagImportErrors {
                                        bundle_name: selected_bundle.clone(),
                                    }
                                }),
                                filter_actions: rsx! {
                                    div { class: "dags-filter-stack",
                                        SearchBar {
                                            default_value: current.get(QueryKey::NamePattern).unwrap_or_default().to_string(),
                                            placeholder: shell.t("dags", "search.dags"),
                                            hotkey: Some(format!("{}+K", meta_key())),
                                            clear_label: shell.t("dags", "search.clear"),
                                            advanced_search: Some(advanced),
                                            on_change: move |value| search.call(value),
                                            on_advanced_search_change: move |enabled| advanced_toggle.call(enabled),
                                        }
                                        div { class: "dags-filter-row",
                                            if has_folder_tree {
                                                button {
                                                    r#type: "button",
                                                    class: if show_folders() {
                                                        "airflow-button airflow-button--ghost airflow-button--sm airflow-icon-button dags-folder-toggle dags-folder-toggle--open"
                                                    } else {
                                                        "airflow-button airflow-button--outline airflow-button--sm airflow-icon-button dags-folder-toggle"
                                                    },
                                                    aria_label: shell.t("dags", if show_folders() { "folders.hide" } else { "folders.show" }),
                                                    title: shell.t("dags", if show_folders() { "folders.hide" } else { "folders.show" }),
                                                    "aria-pressed": if show_folders() { "true" } else { "false" },
                                                    onclick: move |_| {
                                                        let next = !show_folders();
                                                        show_folders.set(next);
                                                        persist_show_folders(next);
                                                    },
                                                    if show_folders() {
                                                        {folder_output_icon(20)}
                                                    } else {
                                                        {folder_input_icon(20)}
                                                    }
                                                }
                                            }
                                            FilterBar {
                                                configs: configs.clone(),
                                                initial_values: initial_filters,
                                                max_visible_filters: 10,
                                                has_external_filters: has_folder_selection,
                                                on_reset: Some(EventHandler::new(move |()| reset_all.call(()))),
                                                on_filters_change: move |values| filter_change.call(values),
                                                advanced_search: vec![
                                                    (QueryKey::NamePattern, advanced),
                                                    (QueryKey::Tags, tags_advanced),
                                                ],
                                                on_advanced_search_change: Some(EventHandler::new(
                                                    move |change| filter_advanced_toggle.call(change),
                                                )),
                                                on_option_search: Some(EventHandler::new(
                                                    move |(key, pattern): (QueryKey, String)| {
                                                        if key == QueryKey::Tags {
                                                            tag_search.call(pattern);
                                                        }
                                                    },
                                                )),
                                                match_modes: match_modes.clone(),
                                                on_match_mode_change: move |change| match_mode_change.call(change),
                                                labels: filters_labels,
                                                preset_filters: Some(rsx! {
                                                    airflow_ui_kit::PresetFiltersMenu {
                                                        labels: preset_labels(&shell),
                                                        current: url(),
                                                    }
                                                }),
                                            }
                                        }
                                    }
                                },
                                presentation_actions: rsx! {
                                    if !show_table() {
                                        div { class: "dags-sort", "data-testid": "sort-by-select",
                                            div { class: "dags-sort-inner",
                                                button {
                                                    r#type: "button",
                                                    class: "dags-sort-trigger",
                                                    aria_label: shell.t("dags", "sort.placeholder"),
                                                    aria_haspopup: "listbox",
                                                    aria_expanded: sort_open(),
                                                    onclick: move |_| sort_open.toggle(),
                                                    span { class: "dags-sort-value", "{sort_label}" }
                                                    span { class: "dags-sort-indicator", aria_hidden: "true", {chevron_down(16)} }
                                                }
                                                if sort_open() {
                                                    div { class: "dags-sort-popup", role: "listbox",
                                                        for (value, label) in sort_items {
                                                            button {
                                                                r#type: "button",
                                                                role: "option",
                                                                class: "dags-sort-option",
                                                                aria_selected: value == sort_current,
                                                                onclick: move |_| {
                                                                    sort_change.call(value.clone());
                                                                    sort_open.set(false);
                                                                },
                                                                "{label}"
                                                            }
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                    }
                                },
                                labels: table_labels,
                            }
                        }
                    }
            }
        }
    }
}

/// The reference's `buildFolderTreeNodes(folders).length > 0`: a single flat bundle produces no
/// nodes, while a folder path in one bundle or more than one bundle (even root-only) does.
fn has_folder_tree_nodes(folders: &[DagFolder]) -> bool {
    let bundles: std::collections::BTreeSet<&str> = folders
        .iter()
        .map(|folder| folder.bundle_name.as_str())
        .collect();
    bundles.len() > 1 || folders.iter().any(|folder| !folder.folder.is_empty())
}

/// The folder tree panel (`DagFolderTree.tsx`), flattened to the folder list the reference builds.
#[component]
fn FolderTree(
    folders: Vec<DagFolder>,
    loading: bool,
    selected_bundle: Option<String>,
    selected_folder: Option<String>,
    on_select: EventHandler<(Option<String>, Option<String>)>,
) -> Element {
    let shell = use_shell();
    if loading {
        return rsx! {
            h2 { class: "dags-folders-title", "{shell.t(\"dags\", \"folders.title\")}" }
            div { class: "dags-folders-skeletons",
                for index in 0..3 {
                    span { key: "{index}", class: "dags-folder-skeleton" }
                }
            }
        };
    }
    let bundles: Vec<String> = folders
        .iter()
        .map(|folder| folder.bundle_name.clone())
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect();
    let multi_bundle = bundles.len() > 1;
    let is_all = selected_bundle.is_none() && selected_folder.is_none();
    rsx! {
        h2 { class: "dags-folders-title", "{shell.t(\"dags\", \"folders.title\")}" }
        div { class: "dags-folders-list",
            button {
                r#type: "button",
                class: if is_all { "dags-folder-row dags-folder-row--selected" } else { "dags-folder-row" },
                onclick: move |_| on_select.call((None, None)),
                "{shell.t(\"dags\", \"folders.all\")}"
            }
            if folders.is_empty() {
                div { class: "dags-folders-empty", "{shell.t(\"dags\", \"folders.empty\")}" }
            }
            if multi_bundle {
                for bundle in &bundles {
                    {
                        let bundle_name = bundle.clone();
                        let selected = selected_bundle.as_deref() == Some(bundle.as_str())
                            && selected_folder.is_none();
                        rsx! {
                            button {
                                r#type: "button",
                                class: if selected { "dags-folder-row dags-folder-row--bundle dags-folder-row--selected" } else { "dags-folder-row dags-folder-row--bundle" },
                                onclick: {
                                    let bundle = bundle_name.clone();
                                    move |_| on_select.call((Some(bundle.clone()), None))
                                },
                                {bundle_icon(14)}
                                "{bundle}"
                            }
                        }
                    }
                }
            }
            for folder in folders.iter().filter(|folder| {
                !folder.folder.is_empty()
                    && (!multi_bundle || selected_bundle.as_deref() == Some(folder.bundle_name.as_str()))
            }) {
                {
                    let bundle = folder.bundle_name.clone();
                    let path = folder.folder.clone();
                    let depth = path.matches('/').count();
                    let selected = selected_bundle.as_deref() == Some(bundle.as_str())
                        && selected_folder.as_deref() == Some(path.as_str());
                    let label = path.rsplit('/').next().unwrap_or(&path).to_string();
                    rsx! {
                        button {
                            r#type: "button",
                            class: if selected { "dags-folder-row dags-folder-row--selected" } else { "dags-folder-row" },
                            style: "padding-inline-start:calc(var(--chakra-spacing-3) + {depth} * var(--chakra-spacing-4))",
                            title: path.clone(),
                            onclick: {
                                let bundle = bundle.clone();
                                let path = path.clone();
                                move |_| on_select.call((Some(bundle.clone()), Some(path.clone())))
                            },
                            {folder_icon(14)}
                            "{label}"
                        }
                    }
                }
            }
        }
    }
}

/// The server has no localStorage; SSR renders the upstream defaults.
fn default_settings() -> UserSettings {
    UserSettings::load(
        &MemoryStorage::new(),
        airflow_ui_api::storage::DynamicDefaults::new("UTC", false),
    )
}

#[cfg(all(feature = "web", target_arch = "wasm32"))]
fn load_browser_settings() -> UserSettings {
    UserSettings::load(
        &BrowserStorage,
        airflow_ui_api::storage::DynamicDefaults::new("UTC", false),
    )
}

fn preset_labels(shell: &crate::shell::ShellContext) -> airflow_ui_kit::PresetLabels {
    airflow_ui_kit::PresetLabels {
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
        cancel: shell.t("common", "cancel"),
    }
}

#[cfg(all(feature = "web", target_arch = "wasm32"))]
fn persist_display(table: bool) {
    let mut storage = BrowserStorage;
    let _ = airflow_ui_api::storage::write(
        &mut storage,
        airflow_ui_api::StorageKey::DagsListDisplay,
        &if table { "table" } else { "card" },
    );
}

#[cfg(not(all(feature = "web", target_arch = "wasm32")))]
fn persist_display(_table: bool) {}

#[cfg(all(feature = "web", target_arch = "wasm32"))]
fn persist_show_folders(show: bool) {
    let mut storage = BrowserStorage;
    let _ = airflow_ui_api::storage::write(
        &mut storage,
        airflow_ui_api::StorageKey::DagsListShowFolders,
        &show,
    );
}

#[cfg(not(all(feature = "web", target_arch = "wasm32")))]
fn persist_show_folders(_show: bool) {}

#[cfg(all(feature = "web", target_arch = "wasm32"))]
struct BrowserStorage;

#[cfg(all(feature = "web", target_arch = "wasm32"))]
impl airflow_ui_api::LocalStorage for BrowserStorage {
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

#[cfg(all(feature = "web", target_arch = "wasm32"))]
async fn debounce() {
    gloo_timers::future::TimeoutFuture::new(200).await;
}

#[cfg(not(all(feature = "web", target_arch = "wasm32")))]
async fn debounce() {}

/// `getMetaKey()` (`utils/getMetaKey.ts`): the Command glyph on a Mac browser, `Ctrl` elsewhere.
fn meta_key() -> &'static str {
    #[cfg(all(feature = "web", target_arch = "wasm32"))]
    {
        if web_sys::window()
            .and_then(|window| window.navigator().app_version().ok())
            .is_some_and(|version| version.contains("Mac"))
        {
            return "⌘";
        }
    }
    "Ctrl"
}

/// `LuFolderOutput` from react-icons 5.7.0 (`DagsList.tsx` open folder toggle).
fn folder_output_icon(size: u32) -> Element {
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
            path { d: "M2 7.5V5a2 2 0 0 1 2-2h3.9a2 2 0 0 1 1.69.9l.81 1.2a2 2 0 0 0 1.67.9H20a2 2 0 0 1 2 2v10a2 2 0 0 1-2 2H4a2 2 0 0 1-2-1.5" }
            path { d: "M2 13h10" }
            path { d: "m5 10-3 3 3 3" }
        }
    }
}

/// `LuFolderInput` from react-icons 5.7.0 (`DagsList.tsx` closed folder toggle).
fn folder_input_icon(size: u32) -> Element {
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
            path { d: "M2 9V5a2 2 0 0 1 2-2h3.9a2 2 0 0 1 1.69.9l.81 1.2a2 2 0 0 0 1.67.9H20a2 2 0 0 1 2 2v10a2 2 0 0 1-2 2H4a2 2 0 0 1-2-2v-1" }
            path { d: "M2 13h10" }
            path { d: "m9 16 3-3-3-3" }
        }
    }
}

fn chevron_down(size: u32) -> Element {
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
            path { d: "m6 9 6 6 6-6" }
        }
    }
}

fn bundle_icon(size: u32) -> Element {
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
            path { d: "m7.5 4.27 9 5.15" }
            path { d: "M21 8a2 2 0 0 0-1-1.73l-7-4a2 2 0 0 0-2 0l-7 4A2 2 0 0 0 3 8v8a2 2 0 0 0 1 1.73l7 4a2 2 0 0 0 2 0l7-4A2 2 0 0 0 21 16Z" }
            path { d: "m3.3 7 8.7 5 8.7-5" }
            path { d: "M12 22V12" }
        }
    }
}

fn folder_icon(size: u32) -> Element {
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
            path { d: "M22 19a2 2 0 0 1-2 2H4a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2h5l2 3h9a2 2 0 0 1 2 2z" }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data::QueryClient;
    use crate::shell::preferences::Bootstrap;
    use crate::shell::provide_shell;

    fn fixture_dag() -> airflow_ui_api::dto::dags::UiDag {
        serde_json::from_value(serde_json::json!({
            "dag_id": "ui_parity_healthy",
            "dag_display_name": "UI parity healthy",
            "is_paused": false,
            "scheduling_state": "active",
            "is_stale": false,
            "last_parsed_time": "2026-01-15T11:59:00Z",
            "last_parse_duration": 0.02,
            "bundle_name": "ui_parity",
            "relative_fileloc": "ui_parity_healthy.py",
            "fileloc": "/opt/airflow/dags/ui_parity_healthy.py",
            "description": "Fixture DAG",
            "timetable_summary": "At 06:00",
            "timetable_description": "At 06:00",
            "timetable_partitioned": false,
            "timetable_periodic": true,
            "tags": [{"name": "ui-parity", "dag_id": "ui_parity_healthy", "dag_display_name": "UI parity healthy"}],
            "max_active_tasks": 16,
            "max_active_runs": 1,
            "max_consecutive_failed_dag_runs": 0,
            "has_task_concurrency_limits": false,
            "has_import_errors": false,
            "next_dagrun_logical_date": "2026-01-16T06:00:00Z",
            "next_dagrun_run_after": "2026-01-16T06:00:00Z",
            "owners": ["ui-parity"],
            "latest_dag_runs": [{
                "id": 1,
                "dag_id": "ui_parity_healthy",
                "run_id": "scheduled__2026-01-15T06:00:00+00:00",
                "logical_date": "2026-01-15T06:00:00Z",
                "run_after": "2026-01-15T06:00:00Z",
                "start_date": "2026-01-15T06:00:03Z",
                "end_date": "2026-01-15T06:00:51Z",
                "state": "success",
                "duration": 48.0
            }],
            "has_unfinished_runs": false,
            "pending_actions": [],
            "is_favorite": false,
            "is_backfillable": true,
            "file_token": "token"
        }))
        .unwrap()
    }

    #[component]
    fn Fixture(dag: airflow_ui_api::dto::dags::UiDag) -> Element {
        use_context_provider(QueryClient::new);
        provide_shell(Bootstrap::default());
        rsx! {
            card::DagCard {
                dag,
                run_state_counts: Some(airflow_ui_api::dto::dags::DagRunStateCounts {
                    queued: 0,
                    running: 0,
                    success: 1,
                    failed: 0,
                }),
                run_state_counts_loading: false,
                state_count_limit: Some(1000),
                recent_tasks: None,
                recent_tasks_loading: false,
                show_recent_tasks: false,
                current: QueryParams::new(),
                confirm_pause: false,
            }
        }
    }

    #[test]
    fn ssr_renders_the_card_and_its_run_cells() {
        let html = dioxus_ssr::render_element(rsx! {
            Fixture { dag: fixture_dag() }
        });
        for expected in [
            "UI parity healthy",
            "ui-parity",
            "At 06:00",
            "Schedule",
            "Latest Run",
            "Next Run",
            "success",
            "recent-run",
            "run-state-counts-ui_parity_healthy",
            "dag-card",
            "toggle-pause",
        ] {
            assert!(html.contains(expected), "missing {expected} in {html}");
        }
    }

    #[test]
    fn page_title_is_the_dags_nav_label() {
        let i18n = airflow_ui_i18n::I18n::new("en");
        assert_eq!(i18n.t("common", "nav.dags", &TranslateArgs::new()), "Dags");
    }

    #[test]
    fn a_folder_tree_needs_a_folder_or_multiple_bundles() {
        let folder = |bundle_name: &str, folder: &str| DagFolder {
            bundle_name: bundle_name.to_string(),
            folder: folder.to_string(),
        };
        assert!(!has_folder_tree_nodes(&[]));
        assert!(!has_folder_tree_nodes(&[folder("dags-folder", "")]));
        assert!(has_folder_tree_nodes(&[folder("dags-folder", "team_a")]));
        assert!(has_folder_tree_nodes(&[
            folder("bundle_a", ""),
            folder("bundle_b", "")
        ]));
    }

    #[test]
    fn table_state_reads_the_url() {
        let params = QueryParams::parse("offset=2&limit=25&sort=-next_dagrun");
        let table = read_table_state(&params, 50);
        assert_eq!(table.page_index, 2);
        assert_eq!(table.page_size, 25);
        assert_eq!(sort_value(&table), "-next_dagrun");
        assert_eq!(
            query::table_url_state(50).defaults.page_size,
            50,
            "the page default comes from fallback_page_limit"
        );
    }
}

#[cfg(all(test, feature = "server"))]
mod server_tests {
    use crate::server::test_ssr::get;
    use dioxus::server::axum::http::StatusCode;

    #[tokio::test]
    async fn ssr_renders_the_dags_page_with_its_data_shell() {
        let (status, content_type, body) = get("/dags").await;
        assert_eq!(status, StatusCode::OK);
        assert!(content_type.starts_with("text/html"));
        assert!(body.contains("Dags"), "{body}");
        assert!(
            body.contains(r#"data-testid="data-table-header""#),
            "{body}"
        );
        assert!(body.contains(r#"class="dags-page""#), "{body}");
        assert!(body.contains(r#"class="airflow-data-table""#), "{body}");
        assert!(body.contains(r#"data-testid="card-no-rows""#), "{body}");
        assert!(body.contains("initial_dioxus_hydration_data"), "{body}");
        assert!(body.contains("<title>Dags - Airflow</title>") || body.contains("Dags - Airflow"));
        assert!(body.contains("401"), "{body}");
    }
}
