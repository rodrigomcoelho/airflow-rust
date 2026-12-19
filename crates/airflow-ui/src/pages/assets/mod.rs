//! `/assets`: the Airflow 3.4.0 asset list (RT-22).
//!
//! Ports `pages/AssetsList/{AssetsList,DependencyPopover}.tsx`, `components/Assets/ListPopover.tsx`
//! and the `CreateAssetEvent` entry point: the searchable table with the four filter-bar pills
//! (`dag_id`, `group_pattern`, `has_events`, last-event range), the last-event/group/dependency/
//! alias/watcher columns, and the per-row "create event" dialog.
//!
//! Data: `/ui/api/assets` (the `/ui/assets` BFF route) and `/ui/api/assets/events` /
//! `/ui/api/assets/materialize` for the dialog, all in-process through `airflow-api-core`
//! (ADR-118). The list keeps the previous page while a filter change loads, like
//! `placeholderData: (prev) => prev`.
//!
//! Stand-ins: the materialize tab triggers the upstream Dag with the reference defaults instead
//! of the full TriggerDAGForm (that form belongs to the Dag routes).

mod modal;
mod query;

use airflow_ui_api::QueryKey;
use airflow_ui_api::dto::assets::{
    AssetResponse, DagScheduleAssetReference, TaskInletAssetReference, TaskOutletAssetReference,
};
use airflow_ui_i18n::TranslateArgs;
use airflow_ui_kit::filters::presets::{
    delete_preset, has_preset_to_save, save_preset, toggle_default,
};
use airflow_ui_kit::filters::{apply_filter_values, read_filter_values};
use airflow_ui_kit::{
    ApiError, DataTable, DataTableColumn, DataTableRow, ErrorAlert, FilterBar, FilterConfig,
    FilterIcon, FilterOption, FilterValues, PresetFilter, PresetFiltersMenu, SearchBar,
    TableDisplay, Time, format_number,
};
use dioxus::document::Title;
use dioxus::prelude::*;

pub(crate) use modal::{CreateAssetEventButton, CreateAssetEventModal};
use query::{AssetsUrlState, current_query, page_url, push_url, replace_url};

use crate::Route;
use crate::data::config::use_config;
use crate::data::error::QueryError;
use crate::data::hooks::{QueryOptions, use_query};
use crate::data::server_fns;
use crate::shell::{filter_bar_labels, table_labels, use_shell};

/// The list owns `/assets` exactly; `/assets/:asset_id` and its tabs are RT-23 and stay on React.
pub(crate) const OWNED_PREFIXES: &[&str] = &[];
pub(crate) const OWNED_ROUTES: &[&str] = &["/assets"];

pub(crate) fn page(route: &Route) -> Option<Element> {
    match route {
        Route::Assets {} => Some(rsx! { AssetsPage {} }),
        _ => None,
    }
}

const ASSETS_CSS: &str = include_str!("assets.css");

/// The page.
#[component]
pub(crate) fn AssetsPage() -> Element {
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
    let title = format!("{} - {instance_name}", shell.t("common", "nav.assets"));
    let multi_team = config.data.as_ref().is_some_and(|config| config.multi_team);

    let initial_url = use_hook(current_query);
    let initial_state = AssetsUrlState::read(&initial_url, fallback_page_size);
    let mut state = use_signal(|| initial_state.clone());
    let mut url = use_signal(|| initial_url.clone());

    let (key, query_string) = state().api_query();
    let assets_query = use_query(
        key,
        move || {
            let query = query_string.clone();
            async move {
                server_fns::assets(Some(query))
                    .await
                    .map_err(QueryError::from_server_fn)
            }
        },
        // `placeholderData: (prev) => prev` keeps the rows while a filter change loads.
        QueryOptions::placeholder(),
    )?;

    let apply = use_callback(move |(next, push): (AssetsUrlState, bool)| {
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
        // `SearchBar` debounces 200 ms upstream; clearing applies immediately.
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
    let search_advanced = use_callback(move |enabled: bool| {
        let mut next = state();
        next.search_advanced = enabled;
        apply.call((next, true));
    });
    let group_advanced = use_callback(move |(key, enabled): (QueryKey, bool)| {
        if key != QueryKey::GroupPattern {
            return;
        }
        let mut next = state();
        next.group_advanced = enabled;
        apply.call((next, true));
    });
    let change_table = use_callback(move |table: airflow_ui_api::TableState| {
        let mut next = state();
        next.page_index = table.page_index;
        next.page_size = table.page_size;
        next.sorting = table.sorting;
        apply.call((next, false));
    });

    // FilterBar configs and the values the current URL describes.
    let filters = filter_configs(&shell);
    let filter_values = read_filter_values(&filters, &url());
    let configs = filters.clone();
    let mut filter_generation = use_signal(|| 0u64);
    let change_filters = use_callback(move |values: FilterValues| {
        let next_generation = *filter_generation.peek() + 1;
        filter_generation.set(next_generation);
        let configs = configs.clone();
        // `useDebouncedCallback`, shared by every pill editor upstream.
        spawn(async move {
            debounce_filter().await;
            if *filter_generation.peek() != next_generation {
                return;
            }
            let mut next_url = url.peek().clone();
            apply_filter_values(&mut next_url, &configs, &values);
            let next = AssetsUrlState::read(&next_url, fallback_page_size);
            apply.call((next, true));
        });
    });

    // Preset filters: the menu is part of the reference filter bar. The store is the in-memory
    // stand-in until FND-19 adds the browser localStorage implementation.
    // shortcut: session-only presets, wire them to localStorage with FND-19.
    let mut presets = use_signal(Vec::<PresetFilter>::new);
    let default_preset = use_signal(|| None::<String>);
    let current_url = url();
    let preset_current = current_url.clone();
    let save = move |preset: PresetFilter| {
        let current = url.peek().clone();
        let mut next = presets();
        save_preset(&mut next, &preset.name, &current);
        presets.set(next);
    };
    let apply_preset = move |preset: PresetFilter| {
        let next_url = preset.params();
        let next = AssetsUrlState::read(&next_url, fallback_page_size);
        apply.call((next, true));
    };
    let remove_preset = {
        let mut presets = presets;
        let mut default_preset = default_preset;
        move |name: String| {
            let mut next = presets();
            let next_default = delete_preset(&mut next, default_preset.peek().as_deref(), &name);
            presets.set(next);
            default_preset.set(next_default);
        }
    };
    let pin_preset = {
        let mut default_preset = default_preset;
        move |name: String| {
            let next = toggle_default(default_preset.peek().as_deref(), &name);
            default_preset.set(next.clone());
            // `defaultPresetOnLanding`: a pinned preset applies only when the page opens with no
            // filters. Here the "landing" is the state where the pin is set.
            if let Some(preset) = next
                .as_deref()
                .and_then(|name| presets().into_iter().find(|preset| preset.name == name))
                && !has_preset_to_save(&url.peek())
            {
                let next_url = preset.params();
                let next_state = AssetsUrlState::read(&next_url, fallback_page_size);
                apply.call((next_state, true));
            }
        }
    };

    let data = assets_query
        .data
        .clone()
        .unwrap_or(airflow_ui_api::dto::assets::AssetCollection {
            assets: Vec::new(),
            total_entries: 0,
        });
    let error = assets_query.error.clone().map(|error| ApiError {
        status: error.status.unwrap_or(0),
        message: error.message.clone(),
        detail: None,
    });
    let columns = columns(&shell);
    let timezone = shell.timezone();
    let rows: Vec<DataTableRow> = data
        .assets
        .iter()
        .map(|asset| row(asset, &timezone, multi_team))
        .collect();

    let current = state();
    let model = "common:asset".to_string();
    let model_for_count = {
        Callback::new(move |count: usize| {
            shell.t_args("common", "asset", &TranslateArgs::new().count(count as f64))
        })
    };
    let model_no_count = shell.t("common", "asset_other");
    let total = data.total_entries.max(0) as usize;
    let is_loading = assets_query.is_loading();
    let search_placeholder = shell.t("assets", "searchPlaceholder");
    let labels = filter_bar_labels(&shell);

    rsx! {
        Title { "{title}" }
        style { dangerous_inner_html: ASSETS_CSS }
        div { class: "assets-page", style: "display:contents",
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
                is_loading,
                labels: table_labels(&shell),
                filter_actions: rsx! {
                    div { class: "assets-filters",
                        SearchBar {
                            default_value: current.search.clone(),
                            placeholder: search_placeholder,
                            hotkey: Some("Ctrl+K".to_string()),
                            clear_label: shell.t("dags", "search.clear"),
                            advanced_search: Some(current.search_advanced),
                            on_change: move |value| search.call(value),
                            on_advanced_search_change: move |enabled| {
                                search_advanced.call(enabled)
                            },
                        }
                        FilterBar {
                            configs: filters.clone(),
                            initial_values: filter_values.clone(),
                            labels: labels.clone(),
                            advanced_search: vec![(
                                QueryKey::GroupPattern,
                                current.group_advanced,
                            )],
                            on_filters_change: move |values| change_filters.call(values),
                            on_advanced_search_change: move |(key, enabled)| {
                                group_advanced.call((key, enabled))
                            },
                            preset_filters: rsx! {
                                PresetFiltersMenu {
                                    presets: presets(),
                                    default_preset: default_preset(),
                                    current: preset_current.clone(),
                                    on_save: save,
                                    on_apply: apply_preset,
                                    on_delete: remove_preset,
                                    on_toggle_default: pin_preset,
                                }
                            },
                        }
                    }
                },
                }
            }
    }
}

/// The column definitions in `createColumns` order (`AssetsList.tsx:39-115`).
fn columns(shell: &crate::shell::ShellContext) -> Vec<DataTableColumn> {
    vec![
        DataTableColumn::text("name", shell.t("assets", "name")),
        DataTableColumn::text(
            "last_asset_event_timestamp",
            shell.t("assets", "lastAssetEvent"),
        ),
        DataTableColumn::text("group", shell.t("assets", "group")),
        DataTableColumn::text("scheduled_dags", shell.t("assets", "scheduledDags")).not_sortable(),
        DataTableColumn::text("producing_tasks", shell.t("assets", "producingTasks"))
            .not_sortable(),
        DataTableColumn::text("consuming_tasks", shell.t("assets", "consumingTasks"))
            .not_sortable(),
        DataTableColumn::text("aliases", shell.t("assets", "aliases")).not_sortable(),
        DataTableColumn::text("watchers", shell.t("assets", "watchers")).not_sortable(),
        DataTableColumn::new("trigger", rsx! {})
            .not_sortable()
            .not_hideable(),
    ]
}

fn row(asset: &AssetResponse, timezone: &str, multi_team: bool) -> DataTableRow {
    let last_event = asset
        .last_asset_event
        .as_ref()
        .and_then(|event| event.timestamp.clone());
    let scheduled: Vec<Dependency> = asset
        .scheduled_dags
        .iter()
        .cloned()
        .map(Dependency::Dag)
        .collect();
    let producing: Vec<Dependency> = asset
        .producing_tasks
        .iter()
        .cloned()
        .map(Dependency::Task)
        .collect();
    let consuming: Vec<Dependency> = asset
        .consuming_tasks
        .iter()
        .cloned()
        .map(|task: TaskInletAssetReference| Dependency::Inlet(task))
        .collect();
    let aliases = asset.aliases.clone();
    let watchers = asset.watchers.clone();
    let id = asset.id;
    let trigger_asset = asset.clone();
    let timezone = timezone.to_string();
    DataTableRow::new(
        id.to_string(),
        vec![
            rsx! {
                a { class: "assets-name-link", href: airflow_ui_api::with_base(format!("/assets/{id}")), "{asset.name}" }
            },
            rsx! {
                Time { datetime: last_event, timezone: timezone.clone() }
            },
            rsx! { "{asset.group}" },
            rsx! { DependenciesPopover { dependencies: scheduled, kind: DependencyKind::Dag, multi_team } },
            rsx! { DependenciesPopover { dependencies: producing, kind: DependencyKind::Task, multi_team } },
            rsx! { DependenciesPopover { dependencies: consuming, kind: DependencyKind::Task, multi_team } },
            rsx! { AliasesPopover { aliases } },
            rsx! { WatchersPopover { watchers } },
            rsx! {
                CreateAssetEventButton { asset: trigger_asset }
            },
        ],
    )
}

fn filter_configs(shell: &crate::shell::ShellContext) -> Vec<FilterConfig> {
    vec![
        FilterConfig::text(QueryKey::DagId, shell.t("common", "dagId")).without_hotkey(),
        FilterConfig::advanced_text(QueryKey::GroupPattern, shell.t("assets", "group"))
            .with_placeholder(shell.t("assets", "filters.groupPlaceholder"))
            .without_hotkey(),
        FilterConfig::select(
            QueryKey::HasEvents,
            shell.t("assets", "filters.hasEvents"),
            vec![
                FilterOption::new(shell.t("common", "yes"), "true"),
                FilterOption::new(shell.t("common", "no"), "false"),
            ],
        )
        .with_icon(FilterIcon::CheckCircle),
        FilterConfig::date_range(
            QueryKey::LastAssetEventTimestampRange,
            shell.t("assets", "filters.lastEventDateRange"),
            QueryKey::LastAssetEventTimestampGte,
            QueryKey::LastAssetEventTimestampLte,
        ),
    ]
}

/// One dependency row: a scheduled Dag, a producing task or a consuming task.
#[derive(Clone, Debug, PartialEq)]
enum Dependency {
    Dag(DagScheduleAssetReference),
    Task(TaskOutletAssetReference),
    Inlet(TaskInletAssetReference),
}

impl Dependency {
    fn key(&self) -> String {
        match self {
            Self::Dag(dag) => dag.dag_id.clone(),
            Self::Task(task) => format!("{}-{}", task.dag_id, task.task_id),
            Self::Inlet(task) => format!("{}-{}", task.dag_id, task.task_id),
        }
    }

    fn href(&self) -> String {
        match self {
            Self::Dag(dag) => format!("/dags/{}", dag.dag_id),
            Self::Task(task) => format!("/dags/{}/tasks/{}", task.dag_id, task.task_id),
            Self::Inlet(task) => format!("/dags/{}/tasks/{}", task.dag_id, task.task_id),
        }
    }

    fn label(&self) -> String {
        match self {
            Self::Dag(dag) => dag.dag_id.clone(),
            Self::Task(task) => format!("{}.{}", task.dag_id, task.task_id),
            Self::Inlet(task) => format!("{}.{}", task.dag_id, task.task_id),
        }
    }

    /// Only the Dag and outlet-task references carry a team; an inlet reference has no team.
    fn team_name(&self) -> Option<&str> {
        match self {
            Self::Dag(dag) => dag.team_name.as_deref(),
            Self::Task(task) => task.team_name.as_deref(),
            Self::Inlet(_) => None,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum DependencyKind {
    Dag,
    Task,
}

/// `DependencyPopover.tsx`: an outline button with the count and the plural noun; the content is
/// a list of Dag or Dag.task links with the owning team in multi-team mode. The button is only
/// rendered with dependencies, like upstream.
#[component]
fn DependenciesPopover(
    dependencies: Vec<Dependency>,
    kind: DependencyKind,
    #[props(default)] multi_team: bool,
) -> Element {
    let shell = use_shell();
    if dependencies.is_empty() {
        return rsx! {};
    }
    let noun_key = match kind {
        DependencyKind::Dag => "dag",
        DependencyKind::Task => "task",
    };
    let noun = shell.t_args(
        "common",
        noun_key,
        &TranslateArgs::new().count(dependencies.len() as f64),
    );
    let label = format!("{} {noun}", format_number(dependencies.len()));
    let mut open = use_signal(|| false);
    rsx! {
        div { class: "assets-popover",
            button {
                r#type: "button",
                class: "airflow-button airflow-button--outline airflow-button--sm",
                aria_haspopup: "dialog",
                aria_expanded: open(),
                onclick: move |_| open.toggle(),
                "{label}"
            }
            if open() {
                div { class: "assets-popover-content", role: "dialog", aria_label: label.clone(),
                    for dependency in dependencies {
                        DependencyRow {
                            key: "{dependency.key()}",
                            dependency,
                            multi_team,
                        }
                    }
                }
            }
        }
    }
}

#[component]
fn DependencyRow(dependency: Dependency, #[props(default)] multi_team: bool) -> Element {
    rsx! {
        div { class: "assets-popover-row",
            a { href: airflow_ui_api::with_base(dependency.href()), "{dependency.label()}" }
            crate::pages::teams::TeamNameWithIcon {
                team_name: dependency.team_name().map(str::to_string),
                multi_team,
            }
        }
    }
}

/// `AliasesPopover` (`components/Assets/ListPopover.tsx`): the alias names, one per row.
#[component]
fn AliasesPopover(aliases: Vec<airflow_ui_api::dto::assets::AssetAliasResponse>) -> Element {
    if aliases.is_empty() {
        return rsx! {};
    }
    let shell = use_shell();
    let noun = shell.t_args(
        "assets",
        "alias",
        &TranslateArgs::new().count(aliases.len() as f64),
    );
    let label = format!("{} {noun}", format_number(aliases.len()));
    let mut open = use_signal(|| false);
    rsx! {
        div { class: "assets-popover",
            button {
                r#type: "button",
                class: "airflow-button airflow-button--outline airflow-button--sm",
                aria_haspopup: "dialog",
                aria_expanded: open(),
                onclick: move |_| open.toggle(),
                "{label}"
            }
            if open() {
                div { class: "assets-popover-content", role: "dialog", aria_label: label.clone(),
                    for alias in aliases {
                        p { key: "{alias.id}", class: "assets-popover-row", "{alias.name}" }
                    }
                }
            }
        }
    }
}

/// `WatchersPopover`: the watcher name plus its trigger's created date.
#[component]
fn WatchersPopover(watchers: Vec<airflow_ui_api::dto::assets::AssetWatcherResponse>) -> Element {
    if watchers.is_empty() {
        return rsx! {};
    }
    let shell = use_shell();
    let timezone = shell.timezone();
    let noun = shell.t_args(
        "assets",
        "watcher",
        &TranslateArgs::new().count(watchers.len() as f64),
    );
    let label = format!("{} {noun}", format_number(watchers.len()));
    let mut open = use_signal(|| false);
    rsx! {
        div { class: "assets-popover",
            button {
                r#type: "button",
                class: "airflow-button airflow-button--outline airflow-button--sm",
                aria_haspopup: "dialog",
                aria_expanded: open(),
                onclick: move |_| open.toggle(),
                "{label}"
            }
            if open() {
                div { class: "assets-popover-content", role: "dialog", aria_label: label.clone(),
                    for watcher in watchers {
                        p { key: "{watcher.trigger_id}", class: "assets-popover-row",
                            "{watcher.name} "
                            Time {
                                datetime: Some(watcher.created_date),
                                timezone: timezone.clone(),
                            }
                        }
                    }
                }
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

#[cfg(all(feature = "web", target_arch = "wasm32"))]
async fn debounce_filter() {
    gloo_timers::future::TimeoutFuture::new(100).await;
}

#[cfg(not(all(feature = "web", target_arch = "wasm32")))]
async fn debounce_filter() {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dependency_links_follow_the_popover() {
        let dag = Dependency::Dag(DagScheduleAssetReference {
            dag_id: "d".into(),
            created_at: String::new(),
            updated_at: String::new(),
            team_name: None,
        });
        assert_eq!(dag.href(), "/dags/d");
        assert_eq!(dag.label(), "d");
        let task = Dependency::Task(TaskOutletAssetReference {
            dag_id: "d".into(),
            task_id: "t".into(),
            created_at: String::new(),
            updated_at: String::new(),
            team_name: None,
        });
        assert_eq!(task.href(), "/dags/d/tasks/t");
        assert_eq!(task.label(), "d.t");
        let inlet = Dependency::Inlet(TaskInletAssetReference {
            dag_id: "d".into(),
            task_id: "t".into(),
            created_at: String::new(),
            updated_at: String::new(),
        });
        assert_eq!(inlet.label(), "d.t");
    }

    use crate::shell::context::provide_shell_with;
    use crate::shell::model::ShellData;
    use crate::shell::preferences::Bootstrap;

    #[component]
    fn Fixture(children: Element) -> Element {
        let _ = provide_shell_with(Bootstrap::default(), ShellData::default());
        rsx! { {children} }
    }

    fn dependency_row(dependency: Dependency, multi_team: bool) -> String {
        dioxus_ssr::render_element(rsx! {
            Fixture { DependencyRow { dependency, multi_team } }
        })
    }

    #[test]
    fn dependency_rows_show_the_team_only_in_multi_team() {
        let dag = Dependency::Dag(DagScheduleAssetReference {
            dag_id: "d".into(),
            created_at: String::new(),
            updated_at: String::new(),
            team_name: Some("team_a".into()),
        });
        let html = dependency_row(dag.clone(), true);
        assert!(html.contains("airflow-team-link"), "{html}");
        assert!(html.contains("href=\"/dags?teams=team_a\""), "{html}");
        assert!(html.contains("airflow-visually-hidden"), "{html}");
        let off = dependency_row(dag, false);
        assert!(!off.contains("airflow-team-link"), "{off}");
        assert!(!off.contains("airflow-icon"), "{off}");

        let inlet = Dependency::Inlet(TaskInletAssetReference {
            dag_id: "d".into(),
            task_id: "t".into(),
            created_at: String::new(),
            updated_at: String::new(),
        });
        let html = dependency_row(inlet, true);
        assert!(!html.contains("airflow-team-link"), "{html}");
        assert!(!html.contains("airflow-icon"), "{html}");
    }
}

#[cfg(all(test, feature = "server"))]
mod server_tests {
    use crate::server::{is_server_fn, test_ssr::get};
    use dioxus::server::axum::http::{Method, StatusCode};

    #[tokio::test]
    async fn ssr_renders_the_assets_page_with_its_data_shell() {
        let (status, content_type, body) = get("/assets").await;
        assert_eq!(status, StatusCode::OK);
        assert!(content_type.starts_with("text/html"));
        assert!(body.contains("Assets"), "{body}");
        assert!(
            body.contains(r#"data-testid="data-table-header""#),
            "{body}"
        );
        assert!(body.contains(r#"class="assets-page""#), "{body}");
        assert!(body.contains(r#"data-testid="table-list""#), "{body}");
        assert!(body.contains(r#"data-testid="search-dags""#), "{body}");
        assert!(
            body.contains(r#"data-testid="add-filter-button""#),
            "{body}"
        );
        for column in [
            "Name",
            "Last Asset Event",
            "Group",
            "Scheduled Dags",
            "Producing Tasks",
            "Consuming Tasks",
            "Aliases",
            "Watchers",
        ] {
            assert!(body.contains(column), "missing column {column}: {body}");
        }
        assert!(body.contains("Preset Filters"), "{body}");
        assert!(body.contains("initial_dioxus_hydration_data"), "{body}");
        // Without a token every server function answers 401; the page still renders its shell.
        assert!(body.contains("401"), "{body}");
    }

    #[test]
    fn the_asset_endpoints_are_registered() {
        assert!(is_server_fn(&Method::GET, "/ui/api/assets"));
        assert!(is_server_fn(&Method::POST, "/ui/api/assets/events"));
        assert!(is_server_fn(&Method::POST, "/ui/api/assets/materialize"));
    }
}
